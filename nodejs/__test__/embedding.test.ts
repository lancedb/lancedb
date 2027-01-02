// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  LargeUtf8,
  makeData,
  makeVector,
  vectorFromArray as pinnedVectorFromArray,
  tableFromArrays,
} from "apache-arrow";
import * as tmp from "tmp";

import { Index, blob, connect, embedding } from "../lancedb";
import {
  Binary,
  Bool,
  type Data,
  DataType,
  Dictionary,
  Field,
  FixedSizeList,
  Float,
  Float16,
  Float32,
  Float64,
  Int32,
  Int64,
  LargeBinary,
  List,
  Schema,
  Struct,
  Table,
  TimestampMicrosecond,
  Type,
  Uint8,
  Utf8,
  convertToTable,
  fromDataToBuffer,
  fromTableToStreamBuffer,
  makeArrowTable,
  tableFromIPC,
  tableToIPC,
} from "../lancedb/arrow";
import { EmbeddingFunction, LanceSchema } from "../lancedb/embedding";
import { embedNonNullTexts } from "../lancedb/embedding/embedding_function";
import { getRegistry, register } from "../lancedb/embedding/registry";
import type { VectorQuery } from "../lancedb/query";
import type { Table as LanceTable } from "../lancedb/table";
import { latestArrow } from "./arrow_versions";

const testOpenAIInteg = process.env.OPENAI_API_KEY == null ? test.skip : test;

describe("embedding functions", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
    getRegistry().reset();
  });

  it.each(["records", "Arrow table"])(
    "uses the embeddingFunction option with a LanceSchema without functions for %s",
    async (input) => {
      @register("length")
      class LengthEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(texts: string[]) {
          return Array.from(texts, (text) => [text.length]);
        }
      }
      const embeddingFunction = {
        function: new LengthEmbedding(),
        sourceColumn: "text",
      };
      const item = new Field("item", new Float32(), true);
      const vector = new FixedSizeList(1, item);
      const records = [{ text: "hello" }];
      const data = input === "records" ? records : makeArrowTable(records);
      const db = await connect(tmpDir.name);

      const table = await db.createTable("test", data, {
        schema: LanceSchema({ text: new Utf8(), vector }),
        embeddingFunction,
      });
      await table.add([{ text: "hi" }]);

      const rows = await table.query().toArray();
      expect(rows.map((row) => row.vector.toArray()[0])).toEqual([5, 2]);

      await expect(
        db.createTable("no_vector", data, {
          schema: LanceSchema({ text: new Utf8() }),
          embeddingFunction,
        }),
      ).rejects.toThrow("the column vector was missing");
    },
  );

  it.each(["createTable", "add", "mergeInsert"] as const)(
    "rejects conflicting Arrow extensions before embedding on %s",
    async (operation) => {
      @register()
      class LengthEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(texts: string[]) {
          return Array.from(texts, (text) => [text.length]);
        }
      }
      const model = new LengthEmbedding();
      const base = LanceSchema({
        id: new Int32(),
        text: model.sourceField(new Utf8()),
        vector: model.vectorField(),
      });
      const geometry = (type: Binary | LargeBinary, crs: string) =>
        new Field(
          "geom",
          type,
          true,
          new Map([
            ["ARROW:extension:name", "geoarrow.wkb"],
            ["ARROW:extension:metadata", JSON.stringify({ crs })],
          ]),
        );
      const target = geometry(new LargeBinary(), "EPSG:4326");
      const input = (field: Field<Binary | LargeBinary>, text: string) => {
        const point = Buffer.alloc(21);
        point[0] = 1; // Little endian WKB.
        point.writeUInt32LE(1, 1); // Point.
        return new Table(new Schema([base.fields[0], base.fields[1], field]), {
          id: pinnedVectorFromArray([1], new Int32()),
          text: pinnedVectorFromArray([text], new Utf8()),
          geom: pinnedVectorFromArray([point], field.type),
        });
      };
      const schema = new Schema([...base.fields, target], base.metadata);
      const conflict = input(geometry(new Binary(), "EPSG:3857"), "conflict");
      const matching = input(target, "valid");
      const db = await connect(tmpDir.name);
      const error = /conflicting Arrow extension for field 'geom'/;

      if (operation === "createTable") {
        await expect(
          db.createTable("points", conflict, { schema }),
        ).rejects.toThrow(error);
        expect(await db.tableNames()).not.toContain("points");
        const table = await db.createTable("points", matching, { schema });
        expect(await table.countRows()).toBe(1);
      } else {
        const table = await db.createEmptyTable("points", schema);
        if (operation === "mergeInsert") {
          await table.add(matching);
          await expect(
            table.mergeInsert("id").whenMatchedUpdateAll().execute(conflict),
          ).rejects.toThrow(error);
          const reopened = await db.openTable("points");
          expect(
            (await reopened.query().toArray()).map((row) => row.text),
          ).toEqual(["valid"]);
        } else {
          await expect(table.add(conflict)).rejects.toThrow(error);
          expect(await (await db.openTable("points")).countRows()).toBe(0);
          await table.add(matching);
          expect(await table.countRows()).toBe(1);
        }
      }
    },
  );

  it("should be able to create a table with an embedding function", async () => {
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }
    const func = new MockEmbeddingFunction();
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "test",
      [
        { id: 1, text: "hello" },
        { id: 2, text: "world" },
      ],
      {
        embeddingFunction: {
          function: func,
          sourceColumn: "text",
        },
      },
    );
    // biome-ignore lint/suspicious/noExplicitAny: test
    const arr = (await table.query().toArray()) as any;
    expect(arr[0].vector).toBeDefined();

    // we round trip through JSON to make sure the vector properly gets converted to an array
    // otherwise it'll be a TypedArray or Vector
    const vector0 = JSON.parse(JSON.stringify(arr[0].vector));
    expect(vector0).toEqual([1, 2, 3]);
  });

  describe.each([
    { type: new Float16(), values: [1.5, -2.5, 7] },
    { type: new Int32(), values: [null, 0, 7] },
  ])("embeddings from $type sources", ({ type, values }) => {
    it.each(["create", "append", "overwrite", "merge insert"] as const)(
      "uses the same source values with or without supplied vectors on %s",
      async (operation) => {
        const calls: { values: (number | null)[]; isArray: boolean }[] = [];
        @register("numeric-source")
        class NumericEmbedding extends EmbeddingFunction<number | null> {
          ndims() {
            return 1;
          }
          embeddingDataType() {
            return new Float32();
          }
          async computeSourceEmbeddings(values: (number | null)[]) {
            calls.push({
              values: Array.from(values),
              isArray: Array.isArray(values),
            });
            return Array.from(values, (value) => [value ?? -99]);
          }
        }

        const model = new NumericEmbedding();
        const schema = LanceSchema({
          id: new Int32(),
          value: model.sourceField(type),
          vector: model.vectorField(),
        });
        const data = values.map((value, id) => ({ id, value }));
        const db = await connect(tmpDir.name);

        const runWrite = async (name: string, records: Data) => {
          if (operation === "create") {
            return db.createTable(name, records, { schema });
          }
          const table = await db.createEmptyTable(name, schema);
          if (operation === "append") {
            await table.add(records);
          } else if (operation === "overwrite") {
            await table.add([{ id: 99, value: 1, vector: [999] }]);
            await table.add(records, { mode: "overwrite" });
          } else {
            await table.add([{ id: 0, value: 1, vector: [999] }]);
            await table
              .mergeInsert("id")
              .whenMatchedUpdateAll()
              .whenNotMatchedInsertAll()
              .execute(records);
          }
          return table;
        };

        // Supplying the last vector shouldn't change the embeddings of the first two rows.
        const mixed = await runWrite("mixed", [
          ...data.slice(0, -1),
          { ...data[2], vector: [7] },
        ]);
        const generated = await runWrite("generated", data);
        const expected = values.map((value) => [value ?? -99]);
        const readVectors = async (table: LanceTable) => {
          const rows = await table.query().toArray();
          return rows
            .sort((a, b) => a.id - b.id)
            .map((row) => Array.from(row.vector as Iterable<number>));
        };
        expect(await readVectors(mixed)).toEqual(expected);
        if (type instanceof Float16) {
          const winner = await generated
            .vectorSearch([-2.5])
            .limit(1)
            .toArray();
          expect(winner.map((row) => row.id)).toEqual([1]);
        }
        expect(await readVectors(generated)).toEqual(expected);
        expect(calls).toEqual([
          { values: values.slice(0, -1), isArray: true },
          { values, isArray: true },
        ]);
      },
    );
  });

  it("passes logical source values from sliced Arrow batches to an explicit embedding", async () => {
    class NumericEmbedding extends EmbeddingFunction<number | null> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(values: (number | null)[]) {
        return values.map((value) => [value ?? -99]);
      }
    }
    const first = pinnedVectorFromArray([42, null, -2.5], new Float16()).slice(
      1,
    );
    const second = pinnedVectorFromArray([8, 7, null, 9], new Float16()).slice(
      1,
      3,
    );
    const data = new Table({ value: first.concat(second) });
    expect(data.batches).toHaveLength(2);

    const db = await connect(tmpDir.name);
    const table = await db.createTable("arrow_input", data, {
      embeddingFunction: {
        function: new NumericEmbedding(),
        sourceColumn: "value",
      },
    });
    const rows = await table.query().toArray();
    expect(rows.map((row) => row.value)).toEqual([null, -2.5, 7, null]);
    expect(
      rows.map((row) => Array.from(row.vector as Iterable<number>)),
    ).toEqual([[-99], [-2.5], [7], [-99]]);
  });

  it("rejects embeddings whose length differs from the column", async () => {
    let dimensions = 3;
    @register("changing-dimensions")
    class ChangingDimensions extends EmbeddingFunction<string> {
      embeddingDataType() {
        return new Float32();
      }

      async computeSourceEmbeddings(values: string[]) {
        return values.map(() => new Array(dimensions).fill(1));
      }
    }
    const db = await connect(tmpDir.name);
    const table = await db.createTable("test", [{ text: "a" }], {
      embeddingFunction: {
        sourceColumn: "text",
        function: new ChangingDimensions(),
      },
    });

    dimensions = 5;
    await expect(table.add([{ text: "b" }])).rejects.toThrow(
      "Expected a vector of length 3 for column 'vector' but found length 5 at row 0",
    );
    expect(await table.countRows()).toBe(1);
  });

  it.each([
    "add",
    "merge insert",
    "Arrow add",
    "explicit embedding",
    "explicit Arrow create",
    "Float16 add",
  ])("fills only null vectors during %s", async (mode) => {
    const calls: string[][] = [];
    @register("mixed-vector-length")
    class TextLength extends EmbeddingFunction<string> {
      ndims() {
        return 2;
      }

      embeddingDataType() {
        return mode === "Float16 add" ? new Float16() : new Float32();
      }

      async computeSourceEmbeddings(texts: string[]) {
        calls.push(Array.from(texts));
        return Array.from(texts, (text) => [text.length, 1]);
      }
    }

    const func = new TextLength();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(
        mode === "Float16 add" ? new Float16() : new Float32(),
      ),
    });
    const records = [
      { id: 1, text: "cached", vector: [100.5, 1] },
      { id: 2, text: "embed-me", vector: null },
      { id: 3, text: "cached", vector: [90.25, 1] },
      { id: 4, text: "also", vector: null },
    ];
    const expected = [
      [100.5, 1],
      [8, 1],
      [90.25, 1],
      [4, 1],
    ];

    if (mode === "explicit embedding") {
      const arrow = await convertToTable(
        records,
        { function: func, sourceColumn: "text" },
        { schema: new Schema(schema.fields) },
      );
      expect(
        Array.from(arrow.getChild("vector")!, (vector) =>
          vector == null ? null : Array.from(vector),
        ),
      ).toEqual(expected);
    } else {
      const db = await connect(tmpDir.name);
      const arrowBatches = () => {
        const first = makeArrowTable(records.slice(0, 2), { schema });
        const last = makeArrowTable(records.slice(2), { schema });
        return new Table([...first.batches, ...last.batches]);
      };
      const table =
        mode === "explicit Arrow create"
          ? await db.createTable("mixed_vectors", arrowBatches(), {
              schema: new Schema(schema.fields),
              embeddingFunction: { function: func, sourceColumn: "text" },
            })
          : await db.createEmptyTable("mixed_vectors", schema);
      if (mode === "merge insert") {
        await table
          .mergeInsert("id")
          .whenNotMatchedInsertAll()
          .execute(records);
      } else if (mode === "Arrow add") {
        await table.add(arrowBatches());
      } else if (mode !== "explicit Arrow create") {
        await table.add(records);
      }
      const vectorType = (await table.schema()).fields.find(
        ({ name }) => name === "vector",
      )?.type as FixedSizeList;
      expect(vectorType.valueType).toEqual(
        mode === "Float16 add" ? new Float16() : new Float32(),
      );
      const rows = await table.query().toArray();
      expect(
        rows
          .sort((a, b) => a.id - b.id)
          .map(({ vector }) => (vector == null ? null : Array.from(vector))),
      ).toEqual(expected);
      const nearest = await table.vectorSearch([8, 1]).limit(1).toArray();
      expect(nearest[0].id).toBe(2);
    }
    expect(calls).toEqual([["embed-me", "also"]]);
  });

  it.each(["explicit", "metadata"] as const)(
    "preserves mixed Arrow Float64 vectors when creating with %s embeddings",
    async (mode) => {
      @register()
      class Float32Embedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }

        embeddingDataType() {
          return new Float32();
        }

        async computeSourceEmbeddings(texts: string[]) {
          return texts.map((text) => [text.length, 1]);
        }
      }

      const func = new Float32Embedding();
      const schema = LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(new Float32()),
      });
      const input = makeArrowTable(
        [
          { text: "cached precision", vector: [16777217, 1] },
          { text: "missing", vector: null },
          { text: "cached range", vector: [1e40, 1] },
        ],
        {
          schema: new Schema([
            new Field("text", new Utf8()),
            new Field(
              "vector",
              new FixedSizeList(2, new Field("item", new Float64(), true)),
              true,
            ),
          ]),
        },
      );

      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "mixed_float64",
        input,
        mode === "metadata"
          ? { schema }
          : {
              schema: new Schema(schema.fields),
              embeddingFunction: { function: func, sourceColumn: "text" },
            },
      );
      const vectors = (await table.schema()).fields.find(
        ({ name }) => name === "vector",
      )?.type as FixedSizeList;
      const rows = await table.query().toArray();
      expect(rows.map(({ vector }) => Array.from(vector))).toEqual([
        [16777217, 1],
        [7, 1],
        [1e40, 1],
      ]);
      expect(vectors.valueType).toEqual(new Float64());
      expect(vectors.listSize).toBe(2);
    },
  );

  it.each([
    "metadata",
    "explicit with schema",
    "explicit without schema",
    "stream buffer",
  ] as const)(
    "casts mixed Arrow variable-size List vectors when creating with %s embeddings",
    async (mode) => {
      const calls: string[][] = [];
      @register("mixed-list-create")
      class ListCreateEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return mode === "explicit without schema" ? undefined : 2;
        }

        embeddingDataType() {
          return new Float32();
        }

        async computeSourceEmbeddings(texts: string[]) {
          calls.push(Array.from(texts));
          return Array.from(texts, (text) => [text.length, 1]);
        }
      }

      const func = new ListCreateEmbedding();
      const schema =
        mode === "explicit without schema"
          ? undefined
          : LanceSchema({
              id: new Int32(),
              text: func.sourceField(new Utf8()),
              vector: func.vectorField(new Float32()),
            });
      const input = tableFromArrays({
        id: Int32Array.from([1, 2]),
        text: ["cached", "missing"],
        vector: [[4.5, 1], null],
      });

      if (mode === "stream buffer") {
        const metaDecoded = tableFromIPC(
          await fromTableToStreamBuffer(input, undefined, schema),
        );
        const explicitDecoded = tableFromIPC(
          await fromTableToStreamBuffer(input, {
            function: func,
            sourceColumn: "text",
          }),
        );
        for (const decoded of [metaDecoded, explicitDecoded]) {
          const vecType = decoded.schema.fields.find(
            ({ name }) => name === "vector",
          )?.type as FixedSizeList;
          expect(vecType.valueType).toEqual(new Float32());
          expect(vecType.listSize).toBe(2);
          expect(
            Array.from(decoded.getChild("vector")!, (v) => Array.from(v)),
          ).toEqual([
            [4.5, 1],
            [7, 1],
          ]);
        }
        expect(calls).toEqual([["missing"], ["missing"]]);
        return;
      }

      const db = await connect(tmpDir.name);
      const createOpts =
        mode === "metadata"
          ? { schema }
          : mode === "explicit with schema"
            ? {
                schema: new Schema(schema!.fields),
                embeddingFunction: { function: func, sourceColumn: "text" },
              }
            : { embeddingFunction: { function: func, sourceColumn: "text" } };

      const table = await db.createTable("mixed_list", input, createOpts);
      const vecType = (await table.schema()).fields.find(
        ({ name }) => name === "vector",
      )?.type as FixedSizeList;
      expect(vecType.valueType).toEqual(new Float32());
      expect(vecType.listSize).toBe(2);
      const rows = (await table.query().toArray()).sort((a, b) => a.id - b.id);
      expect(rows.map(({ vector }) => Array.from(vector))).toEqual([
        [4.5, 1],
        [7, 1],
      ]);
      expect(calls).toEqual([["missing"]]);

      // Rejects a wrong-length vector in the variable-size list.
      const invalidLength = tableFromArrays({
        id: Int32Array.from([1, 2]),
        text: ["bad", "missing"],
        vector: [[1, 2, 3], null],
      });
      if (mode !== "explicit without schema") {
        await expect(
          db.createTable("mixed_list_bad", invalidLength, createOpts),
        ).rejects.toThrow("Expected a vector of length 2 for column 'vector'");
      } else {
        const mismatched = tableFromArrays({
          id: Int32Array.from([1, 2, 3]),
          text: ["first", "bad", "missing"],
          vector: [[1, 2], [1, 2, 3], null],
        });
        await expect(
          db.createTable("mixed_list_bad", mismatched, createOpts),
        ).rejects.toThrow("Expected a vector of length 2 for column 'vector'");
      }

      // Multi-batch and LargeList inputs work through the same cast path.
      if (mode === "metadata") {
        const listSchema = new Schema([
          new Field("id", new Int32(), true),
          new Field("text", new Utf8(), true),
          new Field(
            "vector",
            new List(new Field("item", new Float64(), true)),
            true,
          ),
        ]);
        const b1 = makeArrowTable([{ id: 1, text: "cached", vector: [2, 3] }], {
          schema: listSchema,
        });
        const b2 = makeArrowTable([{ id: 2, text: "embed", vector: null }], {
          schema: listSchema,
        });
        const multiBatch = await db.createTable(
          "mixed_list_batches",
          new Table([...b1.batches, ...b2.batches]),
          { schema },
        );
        const mbRows = (await multiBatch.query().toArray()).sort(
          (a, b) => a.id - b.id,
        );
        expect(mbRows.map(({ vector }) => Array.from(vector))).toEqual([
          [2, 3],
          [5, 1],
        ]);

        if ("LargeList" in Type) {
          const largeListSchema = new latestArrow.Schema([
            new latestArrow.Field("id", new latestArrow.Int32(), true),
            new latestArrow.Field("text", new latestArrow.Utf8(), true),
            new latestArrow.Field(
              "vector",
              new latestArrow.LargeList(
                new latestArrow.Field("item", new latestArrow.Float64(), true),
              ),
              true,
            ),
          ]);
          const largeInput = makeArrowTable(
            [
              { id: 1, text: "cached", vector: [3, 4] },
              { id: 2, text: "embed", vector: null },
            ],
            { schema: largeListSchema },
          );
          const largeTable = await db.createTable(
            "mixed_large_list",
            largeInput,
            { schema },
          );
          const largeRows = (await largeTable.query().toArray()).sort(
            (a, b) => a.id - b.id,
          );
          expect(largeRows.map(({ vector }) => Array.from(vector))).toEqual([
            [3, 4],
            [5, 1],
          ]);
        }
      }
    },
  );

  it.each([
    { operation: "add", inputType: "Float32 fixed-size list" },
    { operation: "add", inputType: "Float64 variable-size list" },
    { operation: "merge insert", inputType: "Float32 fixed-size list" },
    { operation: "merge insert", inputType: "Float64 variable-size list" },
  ])(
    "uses the destination vector type for a mixed Arrow $inputType on $operation",
    async ({ operation, inputType }) => {
      @register()
      class WideEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }

        embeddingDataType() {
          return new Float64();
        }

        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [16777217, 1]);
        }
      }

      const fixedSize = inputType === "Float32 fixed-size list";
      const func = new WideEmbedding();
      const targetPrecision = fixedSize ? new Float64() : new Float32();
      const schema = LanceSchema({
        id: new Int32(),
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(targetPrecision),
      });
      const inputSchema = new Schema([
        new Field("id", new Int32()),
        new Field("text", new Utf8()),
        new Field(
          "vector",
          fixedSize
            ? new FixedSizeList(2, new Field("item", new Float32(), true))
            : new List(new Field("item", new Float64(), true)),
          true,
        ),
      ]);

      const db = await connect(tmpDir.name);
      const table = await db.createEmptyTable("mixed_append", schema);
      const write = async (rows: Table) => {
        if (operation === "merge insert") {
          await table.mergeInsert("id").whenNotMatchedInsertAll().execute(rows);
        } else {
          await table.add(rows);
        }
      };
      await write(
        makeArrowTable([{ id: 3, text: "uncached alone", vector: null }], {
          schema: inputSchema,
        }),
      );
      await write(
        makeArrowTable(
          [
            { id: 1, text: "cached", vector: [4.5, 1] },
            { id: 2, text: "uncached", vector: null },
          ],
          { schema: inputSchema },
        ),
      );

      const rows = await table.query().toArray();
      const computed = fixedSize ? 16777217 : 16777216;
      expect(
        rows
          .sort((a, b) => a.id - b.id)
          .map(({ vector }) => Array.from(vector)),
      ).toEqual([
        [4.5, 1],
        [computed, 1],
        [computed, 1],
      ]);
      const vectorType = (await table.schema()).fields.find(
        ({ name }) => name === "vector",
      )?.type as FixedSizeList;
      expect(vectorType.valueType).toEqual(targetPrecision);
      expect(vectorType.listSize).toBe(2);

      if (!fixedSize) {
        await expect(
          write(
            makeArrowTable(
              [
                { id: 4, text: "invalid length", vector: [1, 2, 3] },
                { id: 5, text: "uncached", vector: null },
              ],
              { schema: inputSchema },
            ),
          ),
        ).rejects.toThrow("Expected a vector of length 2 for column 'vector'");
        expect(await table.countRows()).toBe(3);
      }
    },
  );

  it("casts supplied vectors that share a null bitmap with their items", async () => {
    @register()
    class ZeroEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }

      embeddingDataType() {
        return new Float32();
      }

      async computeSourceEmbeddings(texts: string[]) {
        return texts.map(() => [0]);
      }
    }
    const func = new ZeroEmbedding();
    const schema = LanceSchema({
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const values = Array.from({ length: 64 }, (_, i) => i);
    // Only the first row has no vector.
    const nullBitmap = new Uint8Array(8).fill(255);
    nullBitmap[0] = 254;
    const items = makeData({
      type: new Float64(),
      nullCount: 1,
      nullBitmap,
      data: new Float64Array(values),
    });
    const vector = makeData({
      type: new FixedSizeList(1, new Field("item", items.type, true)),
      nullCount: 1,
      nullBitmap,
      child: items,
    });

    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable("shared_bitmap", schema);
    await table.add(
      new Table({
        text: pinnedVectorFromArray(values.map(String), new Utf8()),
        vector: makeVector(vector),
      }),
    );
    const rows = await table.query().toArray();
    expect(rows.map(({ vector }) => Array.from(vector))).toEqual(
      values.map((value) => [value]),
    );
  });

  it.each([
    { operation: "add", overflow: false },
    { operation: "mergeInsert", overflow: false },
    { operation: "createTable", overflow: false },
    { operation: "add", overflow: true },
    { operation: "mergeInsert", overflow: true },
    { operation: "createTable", overflow: true },
  ])(
    "applies strict casts to cached Arrow vectors on $operation (overflow=$overflow)",
    async ({ operation, overflow }) => {
      @register()
      class FixedEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }

        embeddingDataType() {
          return new Float32();
        }

        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [1, 2]);
        }
      }
      const func = new FixedEmbedding();
      const field = (type: DataType) => new Field("item", type, true);
      const schema = LanceSchema({
        id: new Int32(),
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(
          new FixedSizeList(2, field(overflow ? new Uint8() : new Float32())),
        ),
      });
      const inputSchema = new Schema([
        new Field("id", new Int32()),
        new Field("text", new Utf8()),
        new Field(
          "vector",
          new List(field(overflow ? new Int32() : new Int64())),
          true,
        ),
      ]);
      const input = makeArrowTable(
        [
          {
            id: 0,
            text: "outside the slice",
            vector: overflow ? [9, 8] : [9n, 8n],
          },
          { id: 1, text: "cached", vector: overflow ? [256, -1] : [4n, 1n] },
          { id: 2, text: "embed", vector: null },
        ],
        { schema: inputSchema },
      ).slice(1);

      const db = await connect(tmpDir.name);
      if (operation === "createTable") {
        const create = db.createTable("strict_cast", input, { schema });
        if (overflow) {
          await expect(create).rejects.toThrow(
            "Failed to cast supplied vectors",
          );
          expect(await db.tableNames()).toEqual([]);
        } else {
          const table = await create;
          const rows = await table.query().toArray();
          expect(
            rows
              .sort((a, b) => a.id - b.id)
              .map(({ vector }) => Array.from(vector)),
          ).toEqual([
            [4, 1],
            [1, 2],
          ]);
        }
        return;
      }

      const table = await db.createEmptyTable("strict_cast", schema);
      const write =
        operation === "mergeInsert"
          ? table.mergeInsert("id").whenNotMatchedInsertAll().execute(input)
          : table.add(input);
      if (overflow) {
        await expect(write).rejects.toThrow("Failed to cast supplied vectors");
        expect(await table.countRows()).toBe(0);
      } else {
        await write;
        const rows = await table.query().toArray();
        expect(
          rows
            .sort((a, b) => a.id - b.id)
            .map(({ vector }) => Array.from(vector)),
        ).toEqual([
          [4, 1],
          [1, 2],
        ]);
      }
    },
  );

  it.each(["embedding", "`alternate`"])(
    "searches the column %s bound to the query embedding function",
    async (vectorColumn) => {
      @register()
      class TwoDimensionalEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }

        embeddingDataType() {
          return new Float32();
        }

        async computeSourceEmbeddings(values: string[]) {
          return values.map((text) => (text === "target" ? [0, 0] : [10, 10]));
        }

        async computeQueryEmbeddings(text: string) {
          return text === "wrong dimension" ? [0, 0, 0] : [0, 0];
        }
      }

      const model = new TwoDimensionalEmbedding();
      const schema = LanceSchema({
        id: new Int32(),
        text: model.sourceField(new Utf8()),
        [vectorColumn]: model.vectorField(),
        other: new FixedSizeList(3, new Field("item", new Float32(), true)),
        alternate: new FixedSizeList(2, new Field("item", new Float32(), true)),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "bound_embedding",
        [
          { id: 1, text: "target", other: [10, 10, 10], alternate: [10, 10] },
          { id: 2, text: "other", other: [0, 0, 0], alternate: [0, 0] },
        ],
        { schema },
      );

      for (const mode of ["auto", "vector"]) {
        const rows = await table
          .search("target", mode)
          .select(["id"])
          .limit(1)
          .toArray();
        expect(rows.map((row) => row.id)).toEqual([1]);

        await expect(
          table
            .search("wrong dimension", mode)
            .select(["id"])
            .limit(1)
            .toArray(),
        ).rejects.toThrow(/query dim\(3\).*vector dim\(2\)/);
      }

      const explicit = table.search("wrong dimension", "vector") as VectorQuery;
      const override = await explicit
        .column("other")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(override.map((row) => row.id)).toEqual([2]);
    },
  );

  describe("multi-embedding column selection", () => {
    it("selects the matching embedding model for same-dimension vector and hybrid searches", async () => {
      const queryCalls: string[] = [];

      @register("multi_same_dim_a")
      class ModelA extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "a1" ? [1, 0] : [0, 1]));
        }
        async computeQueryEmbeddings(text: string) {
          queryCalls.push(`A:${text}`);
          return [1, 0];
        }
      }

      @register("multi_same_dim_b")
      class ModelB extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "b1" ? [1, 0] : [0, 1]));
        }
        async computeQueryEmbeddings(text: string) {
          queryCalls.push(`B:${text}`);
          return [0, 1];
        }
      }

      const modelA = new ModelA();
      const modelB = new ModelB();
      const schema = LanceSchema({
        id: new Int32(),
        textA: modelA.sourceField(new Utf8()),
        vecA: modelA.vectorField(),
        textB: modelB.sourceField(new Utf8()),
        vecB: modelB.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "multi_same_dim",
        [
          { id: 1, textA: "a1", textB: "b1" },
          { id: 2, textA: "a2", textB: "b2" },
        ],
        { schema },
      );
      await table.createIndex("textB", { config: Index.fts() });

      const vecRes = await (table.search("hello", "vector") as VectorQuery)
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(vecRes.map((row) => row.id)).toEqual([2]);

      const hybridRes = await (
        table.search("hello", "hybrid", "textB") as VectorQuery
      )
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(hybridRes.map((row) => row.id)).toEqual([2]);

      // Neither query should have invoked ModelA.
      expect(queryCalls).toEqual(["B:hello", "B:hello"]);
    });

    it("selects the matching embedding model when vector columns have different dimensions", async () => {
      @register("multi_diff_dim_a")
      class TwoDimModel extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "a1" ? [1, 0] : [0, 1]));
        }
        async computeQueryEmbeddings() {
          return [1, 0];
        }
      }

      @register("multi_diff_dim_b")
      class ThreeDimModel extends EmbeddingFunction<string> {
        ndims() {
          return 3;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "b1" ? [1, 0, 0] : [0, 1, 0]));
        }
        async computeQueryEmbeddings() {
          return [0, 1, 0];
        }
      }

      const modelA = new TwoDimModel();
      const modelB = new ThreeDimModel();
      const schema = LanceSchema({
        id: new Int32(),
        textA: modelA.sourceField(new Utf8()),
        vecA: modelA.vectorField(),
        textB: modelB.sourceField(new Utf8()),
        vecB: modelB.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "multi_diff_dim",
        [
          { id: 1, textA: "a1", textB: "b1" },
          { id: 2, textA: "a2", textB: "b2" },
        ],
        { schema },
      );

      const resA = await (table.search("q", "vector") as VectorQuery)
        .column("vecA")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(resA.map((row) => row.id)).toEqual([1]);

      const resB = await (table.search("q", "vector") as VectorQuery)
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(resB.map((row) => row.id)).toEqual([2]);
    });

    it("invalidates cached query embedding when reusing a VectorQuery after switching column()", async () => {
      const calls: string[] = [];

      @register("multi_cache_iso_a")
      class ModelA extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "a1" ? [1, 0] : [0, 1]));
        }
        async computeQueryEmbeddings() {
          calls.push("A");
          return [1, 0];
        }
      }

      @register("multi_cache_iso_b")
      class ModelB extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "b1" ? [1, 0] : [0, 1]));
        }
        async computeQueryEmbeddings() {
          calls.push("B");
          return [0, 1];
        }
      }

      const modelA = new ModelA();
      const modelB = new ModelB();
      const schema = LanceSchema({
        id: new Int32(),
        textA: modelA.sourceField(new Utf8()),
        vecA: modelA.vectorField(),
        textB: modelB.sourceField(new Utf8()),
        vecB: modelB.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "multi_cache_iso",
        [
          { id: 1, textA: "a1", textB: "b1" },
          { id: 2, textA: "a2", textB: "b2" },
        ],
        { schema },
      );

      const builder = table.search("hello", "vector") as VectorQuery;
      const first = await builder
        .column("vecA")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(first.map((row) => row.id)).toEqual([1]);

      const second = await builder
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(second.map((row) => row.id)).toEqual([2]);
      expect(calls).toEqual(["A", "B"]);

      // Forward target column through addQueryVector(promise) as well.
      const chained = (table.search("hello", "vector") as VectorQuery)
        .addQueryVector(Promise.resolve([0, 1]))
        .column("vecB")
        .select(["id"])
        .limit(1);
      const chainedRows = await chained.toArray();
      const query0 = chainedRows.filter((row) => row.query_index === 0);
      expect(query0.map((row) => row.id)).toEqual([2]);
      expect(calls).toEqual(["A", "B", "B"]);
    });

    it("matches backtick-quoted and literal column names and falls back on unembedded columns", async () => {
      const calls: string[] = [];

      @register("multi_quote_a")
      class ModelA extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) =>
            v === "a1" ? [1, 0] : v === "a2" ? [0, 1] : [0, 0],
          );
        }
        async computeQueryEmbeddings() {
          calls.push("A");
          return [1, 0];
        }
      }

      @register("multi_quote_b")
      class ModelB extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) =>
            v === "b1" ? [1, 0] : v === "b2" ? [0, 1] : [0, 0],
          );
        }
        async computeQueryEmbeddings() {
          calls.push("B");
          return [0, 1];
        }
      }

      const modelA = new ModelA();
      const modelB = new ModelB();
      const schema = LanceSchema({
        id: new Int32(),
        textA: modelA.sourceField(new Utf8()),
        vecA: modelA.vectorField(),
        textB: modelB.sourceField(new Utf8()),
        "vec`b": modelB.vectorField(),
        other: new FixedSizeList(2, new Field("item", new Float32(), true)),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "multi_quote",
        [
          { id: 1, textA: "a1", textB: "b1", other: [1, 0] },
          { id: 2, textA: "a2", textB: "b2", other: [0, 1] },
        ],
        { schema },
      );

      // Backtick-quoted field path with doubled internal backtick matches literal "vec`b".
      const quotedRes = await (table.search("q", "vector") as VectorQuery)
        .column("`vec``b`")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(quotedRes.map((row) => row.id)).toEqual([2]);

      // Unembedded column falls back to the first embedding entry (vecA -> ModelA: [1, 0]).
      const fallbackRes = await (table.search("q", "vector") as VectorQuery)
        .column("other")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(fallbackRes.map((row) => row.id)).toEqual([1]);

      // Backtick-quoted identifiers decode as field paths before matching metadata.
      const escapedSchema = LanceSchema({
        id: new Int32(),
        textLit: modelA.sourceField(new Utf8()),
        alternate: modelA.vectorField(),
        textQuoted: modelB.sourceField(new Utf8()),
        "`alternate`": modelB.vectorField(),
      });
      const escapedTable = await db.createTable(
        "multi_quote_literal",
        [
          { id: 1, textLit: "a1", textQuoted: "b3" },
          { id: 2, textLit: "a3", textQuoted: "b2" },
          { id: 3, textLit: "a2", textQuoted: "b1" },
        ],
        { schema: escapedSchema },
      );

      // Single backticks resolve to column "alternate" (ModelA: [1, 0]).
      calls.length = 0;
      const singleQuotedRes = await (
        escapedTable.search("q", "vector") as VectorQuery
      )
        .column("`alternate`")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(calls).toEqual(["A"]);
      expect(singleQuotedRes.map((row) => row.id)).toEqual([1]);

      // Triple backticks decode to literal column "`alternate`" (ModelB: [0, 1]).
      calls.length = 0;
      const tripleQuotedRes = await (
        escapedTable.search("q", "vector") as VectorQuery
      )
        .column("```alternate```")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(calls).toEqual(["B"]);
      expect(tripleQuotedRes.map((row) => row.id)).toEqual([2]);

      // Backtick-quoted spaced column matches literal "vec b"; unquoted "vec.b"
      // addresses nested struct field vec.b and falls back to entries[0] (ModelA).
      const dottedSchema = LanceSchema({
        id: new Int32(),
        textA: modelA.sourceField(new Utf8()),
        vecA: modelA.vectorField(),
        textB: modelB.sourceField(new Utf8()),
        "vec b": modelB.vectorField(),
        vec: new Struct([
          new Field(
            "b",
            new FixedSizeList(2, new Field("item", new Float32(), true)),
            true,
          ),
        ]),
      });
      const dottedTable = await db.createTable(
        "multi_quote_dotted",
        [
          { id: 1, textA: "a1", textB: "b3", vec: { b: [1, 0] } },
          { id: 2, textA: "a3", textB: "b2", vec: { b: [0, 0] } },
          { id: 3, textA: "a2", textB: "b1", vec: { b: [0, 1] } },
        ],
        { schema: dottedSchema },
      );

      calls.length = 0;
      const quotedSpacedRes = await (
        dottedTable.search("q", "vector") as VectorQuery
      )
        .column("`vec b`")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(calls).toEqual(["B"]);
      expect(quotedSpacedRes.map((row) => row.id)).toEqual([2]);

      calls.length = 0;
      const unquotedDottedRes = await (
        dottedTable.search("q", "vector") as VectorQuery
      )
        .column("vec.b")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(calls).toEqual(["A"]);
      expect(unquotedDottedRes.map((row) => row.id)).toEqual([1]);
    });

    it("does not initialize unrelated or failing embedding columns and reuses cached instances", async () => {
      let initA = 0;
      let initB = 0;
      let failA = false;

      @register("multi_isolate_a", { safeToRestore: true })
      class FailingModelA extends EmbeddingFunction<string> {
        async init() {
          initA += 1;
          if (failA) {
            throw new Error("ModelA should not be initialized");
          }
        }
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map(() => [1, 0]);
        }
        async computeQueryEmbeddings() {
          return [1, 0];
        }
      }

      @register("multi_isolate_b", { safeToRestore: true })
      class HealthyModelB extends EmbeddingFunction<string> {
        async init() {
          initB += 1;
        }
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((v) => (v === "b1" ? [1, 0] : [0, 1]));
        }
        async computeQueryEmbeddings() {
          return [0, 1];
        }
      }

      const modelA = new FailingModelA();
      const modelB = new HealthyModelB();
      const schema = LanceSchema({
        id: new Int32(),
        textA: modelA.sourceField(new Utf8()),
        vecA: modelA.vectorField(),
        textB: modelB.sourceField(new Utf8()),
        vecB: modelB.vectorField(),
      });
      const db = await connect(tmpDir.name);
      await db.createTable(
        "multi_isolate",
        [
          { id: 1, textA: "a1", textB: "b1" },
          { id: 2, textA: "a2", textB: "b2" },
        ],
        { schema },
      );

      failA = true;
      initA = 0;
      initB = 0;

      // Reopen table so TableEmbeddingFunctionCache starts cold and must restore from metadata.
      const reopened = await db.openTable("multi_isolate");
      const first = await (reopened.search("q", "vector") as VectorQuery)
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      const second = await (reopened.search("q", "vector") as VectorQuery)
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();

      expect(first.map((row) => row.id)).toEqual([2]);
      expect(second.map((row) => row.id)).toEqual([2]);
      expect(initA).toBe(0);
      expect(initB).toBe(1);

      // Switching between columns and interleaving table.add() must not evict or re-init cached entries.
      failA = false;
      const switchToA = await (reopened.search("q", "vector") as VectorQuery)
        .column("vecA")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(switchToA.length).toBe(1);
      expect(initA).toBe(1);
      expect(initB).toBe(1);

      const switchToB = await (reopened.search("q", "vector") as VectorQuery)
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(switchToB.map((row) => row.id)).toEqual([2]);
      expect(initA).toBe(1);
      expect(initB).toBe(1);

      await reopened.add([{ id: 3, textA: "a3", textB: "b3" }]);

      const afterAddB = await (reopened.search("q", "vector") as VectorQuery)
        .column("vecB")
        .select(["id"])
        .limit(2)
        .toArray();
      expect(afterAddB.map((row) => row.id).sort()).toEqual([2, 3]);
      expect(initA).toBe(1);
      expect(initB).toBe(1);

      const afterAddA = await (reopened.search("q", "vector") as VectorQuery)
        .column("vecA")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(afterAddA.length).toBe(1);
      expect(initA).toBe(1);
      expect(initB).toBe(1);

      // Also succeed when the unrelated column's model is no longer registered.
      getRegistry().reset();
      getRegistry().register("multi_isolate_b", { safeToRestore: true })(
        HealthyModelB,
      );
      const reopenedUnregistered = await db.openTable("multi_isolate");
      const res = await (
        reopenedUnregistered.search("q", "vector") as VectorQuery
      )
        .column("vecB")
        .select(["id"])
        .limit(1)
        .toArray();
      expect(res.map((row) => row.id)).toEqual([2]);
    });
  });

  it("should be able to append and upsert using embedding function", async () => {
    @register()
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }
    const func = new MockEmbeddingFunction();
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "test",
      [
        { id: 1, text: "hello" },
        { id: 2, text: "world" },
      ],
      {
        embeddingFunction: {
          function: func,
          sourceColumn: "text",
        },
      },
    );

    const schema = await table.schema();
    expect(schema.metadata.get("embedding_functions")).toBeDefined();

    // Append some new data
    const data1 = [
      { id: 3, text: "forest" },
      { id: 4, text: "mountain" },
    ];
    await table.add(data1);

    // Upsert some data
    const data2 = [
      { id: 5, text: "river" },
      { id: 2, text: "canyon" },
    ];
    await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute(data2);

    const rows = await table.query().toArray();
    rows.sort((a, b) => a.id - b.id);
    const texts = rows.map((row) => row.text);
    expect(texts).toEqual(["hello", "canyon", "forest", "mountain", "river"]);
    const vectorsDefined = rows.map(
      (row) => row.vector !== undefined && row.vector !== null,
    );
    expect(vectorsDefined).toEqual(new Array(5).fill(true));
  });

  it("keeps the columns a mergeInsert source leaves out", async () => {
    @register()
    class LengthEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(texts: string[]) {
        return texts.map((text) => [text.length]);
      }
    }
    const func = new LengthEmbedding();
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "partial_merge",
      [
        { id: 1, text: "hello", title: "a" },
        { id: 2, text: "world", title: "b" },
      ],
      { embeddingFunction: { function: func, sourceColumn: "text" } },
    );
    const rows = async () => {
      const result = await table.query().toArray();
      return result
        .map(({ id, text, title, vector }) => ({
          id,
          text,
          title,
          vector: vector && [...vector],
        }))
        .sort((x, y) => x.id - y.id);
    };
    const merge = () => table.mergeInsert("id").whenMatchedUpdateAll();

    await merge().execute([{ id: 1, text: "hello again" }]);
    expect(await rows()).toEqual([
      { id: 1, text: "hello again", title: "a", vector: [11] },
      { id: 2, text: "world", title: "b", vector: [5] },
    ]);

    await merge().execute([{ id: 1, title: "c" }]);
    expect((await rows())[0]).toEqual({
      id: 1,
      text: "hello again",
      title: "c",
      vector: [11],
    });

    await merge().execute([{ id: 1, title: "d", text: undefined }]);
    expect((await rows())[0]).toEqual({
      id: 1,
      text: "hello again",
      title: "d",
      vector: [11],
    });

    await merge().execute([{ id: 1, vector: [7] }]);
    expect((await rows())[0]).toEqual({
      id: 1,
      text: "hello again",
      title: "d",
      vector: [7],
    });

    await merge()
      .whenNotMatchedInsertAll()
      .execute([
        { id: 2, text: "hi" },
        { id: 3, text: "new" },
      ]);
    expect((await rows()).slice(1)).toEqual([
      { id: 2, text: "hi", title: "b", vector: [2] },
      { id: 3, text: "new", title: null, vector: [3] },
    ]);

    await table
      .mergeInsert("id")
      .whenNotMatchedBySourceDelete({ where: "id = 3" })
      .execute([]);
    expect((await rows()).map(({ id }) => id)).toEqual([1, 2]);
  });

  it("converts Arrow columns whose type differs from the table's", async () => {
    @register()
    class LengthEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(texts: string[]) {
        return Array.from(texts, (text) => [text.length]);
      }
    }
    const func = new LengthEmbedding();
    const db = await connect(tmpDir.name);
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const expected = [
      { id: 1, text: "hello", vector: [5] },
      { id: 2, text: "hi", vector: [2] },
    ];
    const rows = async (table: LanceTable) =>
      (await table.query().toArray()).map(({ id, text, vector }) => ({
        id,
        text,
        vector: [...vector],
      }));

    const ids = [1, 2];
    const texts = ["hello", "hi"];
    const sources = {
      float64: new Table({
        id: pinnedVectorFromArray(ids, new Float64()),
        text: pinnedVectorFromArray(texts, new Utf8()),
      }),
      largeUtf8: new Table({
        id: pinnedVectorFromArray(ids, new Int32()),
        text: pinnedVectorFromArray(texts, new LargeUtf8()),
      }),
      // tableFromArrays encodes strings as dictionaries
      dictionary: tableFromArrays({ id: Int32Array.from(ids), text: texts }),
    };
    for (const [name, source] of Object.entries(sources)) {
      const table = await db.createEmptyTable(name, schema);
      await table.add(source);
      expect(await rows(table)).toEqual(expected);
    }

    // A merge rejects lossy numeric casts.
    const merged = await db.createTable("merged", expected, { schema });
    const merge = () => merged.mergeInsert("id").whenMatchedUpdateAll();
    await merge().execute(sources.largeUtf8);
    expect(await rows(merged)).toEqual(expected);
    await expect(merge().execute(sources.float64)).rejects.toThrow(
      "cannot safely cast merge field 'id' from Float64 to Int32",
    );
    expect(await rows(merged)).toEqual(expected);
  });

  it("fills the columns an Arrow table leaves out with nulls", async () => {
    @register()
    class LengthEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(texts: string[]) {
        return Array.from(texts, (text) => [text.length]);
      }
    }
    const func = new LengthEmbedding();
    const db = await connect(tmpDir.name);
    const base = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const item = (type: DataType) => new Field("item", type, true);
    const types: Record<string, DataType> = {
      utf8: new Utf8(),
      int32: new Int32(),
      binary: new Binary(),
      timestamp: new TimestampMicrosecond(),
      dictionary: new Dictionary(new Utf8(), new Int32()),
      list: new List(item(new Int32())),
      fixedSizeList: new FixedSizeList(2, item(new Float32())),
      struct: new Struct([
        new Field("name", new Utf8(), true),
        new Field("vec", new FixedSizeList(2, item(new Float32())), true),
      ]),
    };
    const extra = (nullable: boolean) =>
      new Schema(
        [
          ...base.fields,
          ...Object.entries(types).map(
            ([name, type]) => new Field(name, type, nullable),
          ),
          blob("blob"),
        ],
        base.metadata,
      );
    const records = [
      { id: 1, text: "hello" },
      { id: 2, text: "hi" },
    ];
    const source = new Table({
      id: pinnedVectorFromArray([1, 2], new Int32()),
      text: pinnedVectorFromArray(["hello", "hi"], new Utf8()),
    });
    const rows = async (table: LanceTable) =>
      (await table.query().toArray()).map((row) => JSON.stringify(row));

    const fromRecords = await db.createEmptyTable("records", extra(true));
    await fromRecords.add(records);
    const fromArrow = await db.createEmptyTable("arrow", extra(true));
    await fromArrow.add(source);
    expect(await rows(fromArrow)).toEqual(await rows(fromRecords));
    const [first] = await fromArrow.query().toArray();
    expect([...first.vector]).toEqual([5]);
    expect(first.utf8).toBeNull();
    expect(first.fixedSizeList).toBeNull();
    expect(first.struct.vec).toBeNull();

    const required = await db.createEmptyTable("required", extra(false));
    await expect(required.add(source)).rejects.toThrow(
      "declared as non-nullable but contains null values",
    );

    // Vectors that are already there do not need their source column.
    const vectors = await db.createEmptyTable("vectors", base);
    await vectors.add(
      new Table({
        id: pinnedVectorFromArray([1], new Int32()),
        vector: pinnedVectorFromArray(
          [[7]],
          new FixedSizeList(1, item(new Float32())),
        ),
      }),
    );
    const [row] = await vectors.query().toArray();
    expect(row.text).toBeNull();
    expect([...row.vector]).toEqual([7]);
  });

  it("stores null for a left-out struct that has a required field", async () => {
    class RequiredFieldEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(texts: string[]) {
        return Array.from(texts, (text) => [text.length]);
      }
    }
    getRegistry().register("required-field")(RequiredFieldEmbedding);
    const func = new RequiredFieldEmbedding();
    const embedding = LanceSchema({
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const inner = new Struct([
      new Field("flag", new Bool(), false),
      new Field("big", new Int64(), false),
      new Field("note", new Utf8(), true),
    ]);
    const outer = new Struct([
      new Field("name", new Utf8(), true),
      new Field("inner", inner, true),
    ]);
    const fields = (required?: string) => [
      new Field("text", new Utf8(), true),
      new Field("inner", inner, required !== "inner"),
      new Field("outer", outer, required !== "outer"),
      new Field("given", outer, true),
    ];
    const records = [{ text: "hello", given: { name: "a" } }];
    const source = new Table({
      text: pinnedVectorFromArray(["hello"], new Utf8()),
      given: pinnedVectorFromArray([{ name: "a", inner: null }], outer),
    });
    const withEmbedding = (required?: string) =>
      new Schema(
        [...fields(required), embedding.fields[1]],
        embedding.metadata,
      );

    const db = await connect(tmpDir.name);
    const plain = await db.createTable("plain", records, {
      schema: new Schema(fields()),
    });
    const embedded = await db.createTable("embedded", records, {
      schema: withEmbedding(),
    });
    await embedded.add(records);
    await embedded.add(source);
    // Only some of the records leave the structs out.
    const value = { name: "b", inner: { flag: true, big: 7n } };
    const full = {
      text: "full",
      inner: value.inner,
      outer: value,
      given: value,
    };
    await plain.add([...records, full]);
    await embedded.add([...records, full]);
    expect(await plain.countRows()).toBe(3);
    expect(await embedded.countRows()).toBe(5);
    for (const table of [plain, embedded]) {
      const rows = await table.query().where("text = 'hello'").toArray();
      expect(rows).toHaveLength((await table.countRows()) - 1);
      for (const row of rows) {
        expect([row.inner, row.outer]).toEqual([null, null]);
        expect([row.given.name, row.given.inner]).toEqual(["a", null]);
      }
    }

    for (const name of ["inner", "outer"]) {
      const required = await db.createEmptyTable(name, withEmbedding(name));
      await expect(required.add(records)).rejects.toThrow(/non-nullable/);
      await expect(required.add(source)).rejects.toThrow(/non-nullable/);
    }
    // The null inside a left-out required struct must not hide the error.
    const time = new Struct([
      new Field("at", new TimestampMicrosecond(), false),
    ]);
    const holder = new Struct([new Field("inner", time, true)]);
    const strict = await db.createEmptyTable(
      "strict",
      new Schema([
        new Field("text", new Utf8(), true),
        new Field("holder", holder, false),
      ]),
    );
    await expect(
      strict.add([
        { text: "left out" },
        { text: "full", holder: { inner: { at: new Date(0) } } },
      ]),
    ).rejects.toThrow(/non-nullable/);
    // Nor may a hidden row give a missing required boolean a value.
    const flag = new Struct([new Field("flag", new Bool(), false)]);
    const flags = new Struct([new Field("inner", flag, true)]);
    const nested = await db.createEmptyTable(
      "nested",
      new Schema([
        new Field("text", new Utf8(), true),
        new Field(
          "outer",
          new Struct([new Field("flags", flags, false)]),
          true,
        ),
      ]),
    );
    await expect(
      nested.add([{ text: "partial", outer: {} }, { text: "left out" }]),
    ).rejects.toThrow(/non-nullable/);
  });

  it("uses the incoming Arrow schema when overwriting an embedding table", async () => {
    @register("overwrite-schema")
    class TestEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(values: string[]) {
        return values.map((value) => [value.length]);
      }
    }

    const db = await connect(tmpDir.name);
    const embedding = new TestEmbedding();
    const schema = LanceSchema({
      text: embedding.sourceField(new Utf8()),
      vector: embedding.vectorField(),
    });
    const table = await db.createTable("embeddings", [{ text: "old" }], {
      schema,
    });

    await table.add([{ text: "new row" }], { mode: "overwrite" });
    const [embedded] = await table.query().toArray();
    expect([...embedded.vector]).toEqual([7]);
    expect((await table.schema()).metadata.has("embedding_functions")).toBe(
      true,
    );

    const incoming = makeArrowTable([{ text: "fresh", vector: null }], {
      schema,
    });
    await table.add(incoming, { mode: "overwrite" });
    const reopened = await db.openTable("embeddings");
    const [fresh] = await reopened.query().toArray();
    expect(fresh.text).toBe("fresh");
    expect(fresh.vector?.toJSON()).toEqual([5]);

    const replacementSchema = new Schema(
      [new Field("replacement", new Utf8(), true)],
      new Map([["schema-version", "v2"]]),
    );
    const replacement = makeArrowTable([{ replacement: "new schema" }], {
      schema: replacementSchema,
    });
    await table.add(replacement, { mode: "overwrite" });

    expect(await table.schema()).toEqual(replacementSchema);
    const rows = await table.query().toArray();
    expect(rows.map((row) => row.toJSON())).toEqual([
      { replacement: "new schema" },
    ]);
  });

  it.each(["populated", "missing"])(
    "overwrites from two Arrow IPC batches with %s vectors",
    async (vectors) => {
      class ProducerEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((value) => [value.length, value.length + 1]);
        }
      }
      if (vectors === "missing") {
        register()(ProducerEmbedding);
      }
      const embedding = new ProducerEmbedding();
      const schema = LanceSchema({
        text: embedding.sourceField(new Utf8()),
        vector: embedding.vectorField(),
      });
      const first = makeArrowTable(
        [{ text: "first", vector: vectors === "missing" ? null : [17, 18] }],
        { schema },
      );
      const second = makeArrowTable(
        [{ text: "next", vector: vectors === "missing" ? null : [77, 78] }],
        { schema },
      );
      const source = new Table(schema, [...first.batches, ...second.batches]);
      const incoming = tableFromIPC(tableToIPC(source, "file"));
      expect(incoming.batches).toHaveLength(2);

      const db = await connect(tmpDir.name);
      const table = await db.createTable("arrow_import", [{ previous: true }]);
      await table.add(incoming, { mode: "overwrite" });
      const reopened = await db.openTable("arrow_import");
      expect((await reopened.schema()).metadata).toEqual(schema.metadata);
      const rows = await reopened.query().toArray();
      expect(rows).toHaveLength(2);
      expect(
        Object.fromEntries(rows.map((row) => [row.text, [...row.vector]])),
      ).toEqual(
        vectors === "missing"
          ? { first: [5, 6], next: [4, 5] }
          : { first: [17, 18], next: [77, 78] },
      );
    },
  );

  it("should be able to create an empty table with an embedding function", async () => {
    @register()
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }
    const schema = new Schema([
      new Field("text", new Utf8(), true),
      new Field(
        "vector",
        new FixedSizeList(3, new Field("item", new Float32(), true)),
        true,
      ),
    ]);

    const func = new MockEmbeddingFunction();
    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable("test", schema, {
      embeddingFunction: {
        function: func,
        sourceColumn: "text",
      },
    });
    const outSchema = await table.schema();
    expect(outSchema.metadata.get("embedding_functions")).toBeDefined();
    await table.add([{ text: "hello world" }]);

    // biome-ignore lint/suspicious/noExplicitAny: test
    const arr = (await table.query().toArray()) as any;
    expect(arr[0].vector).toBeDefined();

    // we round trip through JSON to make sure the vector properly gets converted to an array
    // otherwise it'll be a TypedArray or Vector
    const vector0 = JSON.parse(JSON.stringify(arr[0].vector));
    expect(vector0).toEqual([1, 2, 3]);
  });

  it("preserves embedding_functions metadata on empty createTable when vector column exists", async () => {
    @register("empty-create-table-mock")
    class EmptyCreateTableMockEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }

    const schema = new Schema([
      new Field("text", new Utf8(), true),
      new Field(
        "vector",
        new FixedSizeList(3, new Field("item", new Float32(), true)),
        true,
      ),
    ]);
    const func = new EmptyCreateTableMockEmbedding();
    const db = await connect(tmpDir.name);

    const fromRecords = await db.createTable("empty_records", [], {
      schema,
      embeddingFunction: {
        function: func,
        sourceColumn: "text",
      },
    });
    expect(
      (await fromRecords.schema()).metadata.get("embedding_functions"),
    ).toBeDefined();
    await fromRecords.add([{ text: "hello world" }]);
    // biome-ignore lint/suspicious/noExplicitAny: test
    const rowsFromRecords = (await fromRecords.query().toArray()) as any[];
    expect(Array.from(rowsFromRecords[0].vector)).toEqual([1, 2, 3]);

    const customSchema = new Schema(
      schema.fields,
      new Map([["custom", "keep-me"]]),
    );
    const emptyArrow = new Table(customSchema);
    const fromArrow = await db.createTable("empty_arrow", emptyArrow, {
      embeddingFunction: {
        function: func,
        sourceColumn: "text",
      },
    });
    const fromArrowSchema = await fromArrow.schema();
    expect(fromArrowSchema.metadata.get("embedding_functions")).toBeDefined();
    expect(fromArrowSchema.metadata.get("custom")).toBe("keep-me");
    await fromArrow.add([{ text: "hello arrow" }]);
    // biome-ignore lint/suspicious/noExplicitAny: test
    const rowsFromArrow = (await fromArrow.query().toArray()) as any[];
    expect(Array.from(rowsFromArrow[0].vector)).toEqual([1, 2, 3]);
  });

  it("should append multiple Python embeddings with the same alias", async () => {
    @register("python-mock", { safeToRestore: true })
    // biome-ignore lint/correctness/noUnusedVariables: the decorator registers this class
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map((value) =>
          value === "hello world" ? [1, 2, 3] : [4, 5, 6],
        );
      }
    }

    const metadata = new Map([
      [
        "embedding_functions",
        '[{"source_column":"text1","vector_column":"vector1","name":"python-mock","model":{}},{"source_column":"text2","vector_column":"vector2","name":"python-mock","model":{}}]',
      ],
    ]);
    const schema = new Schema(
      [
        new Field("text1", new Utf8(), true),
        new Field("text2", new Utf8(), true),
        new Field(
          "vector1",
          new FixedSizeList(3, new Field("item", new Float32(), true)),
          true,
        ),
        new Field(
          "vector2",
          new FixedSizeList(3, new Field("item", new Float32(), true)),
          true,
        ),
      ],
      metadata,
    );

    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable("test", schema);
    await table.add([{ text1: "hello world", text2: "goodbye world" }]);

    const rows = await table.query().toArray();
    expect(JSON.parse(JSON.stringify(rows[0].vector1))).toEqual([1, 2, 3]);
    expect(JSON.parse(JSON.stringify(rows[0].vector2))).toEqual([4, 5, 6]);
  });

  it("should append generated vectors to a non-nullable schema", async () => {
    @register("non_nullable_schema_test")
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float64();
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }

    const schema = new Schema([
      new Field("id", new Int32()),
      new Field("text", new Utf8()),
      new Field("type", new Utf8()),
      new Field(
        "vector",
        new FixedSizeList(3, new Field("item", new Float64())),
      ),
    ]);
    const func = new MockEmbeddingFunction();
    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable("test_non_nullable", schema, {
      embeddingFunction: {
        function: func,
        sourceColumn: "text",
      },
    });

    const data = [
      { id: 1, text: "Carrot", type: "vegetable" },
      { id: 2, text: "Apple", type: "fruit" },
    ];
    const buffer = await fromDataToBuffer(
      data,
      undefined,
      await table.schema(),
    );
    const generatedTable = tableFromIPC(buffer);
    const vectorField = generatedTable.schema.fields.find(
      (field) => field.name === "vector",
    );
    expect(vectorField?.nullable).toBe(false);

    await table.add(data);

    const rows = await table.query().toArray();
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect([...row.vector]).toEqual([1, 2, 3]);
    }
  });

  it("rejects columns that are not in the table's schema", async () => {
    @register()
    class LengthEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(texts: string[]) {
        return Array.from(texts, (text) => [text.length]);
      }
    }
    const func = new LengthEmbedding();
    const db = await connect(tmpDir.name);
    const base = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const info = new Struct([new Field("page", new Int32(), true)]);
    const table = await db.createEmptyTable(
      "test",
      new Schema(
        [...base.fields, new Field("info", info, true)],
        base.metadata,
      ),
    );

    const records = [
      { id: 1, text: "hello" },
      { id: 2, text: "hi", subtitle: "x" },
    ];
    const nested = [{ id: 1, text: "hello", info: { page: 1, pages: 2 } }];
    const arrow = new Table({
      id: pinnedVectorFromArray([1], new Int32()),
      text: pinnedVectorFromArray(["hello"], new Utf8()),
      vector: pinnedVectorFromArray(
        [[5]],
        new FixedSizeList(1, new Field("item", new Float32(), true)),
      ),
      info: pinnedVectorFromArray([{ page: 1 }], info),
      subtitle: pinnedVectorFromArray(["x"], new Utf8()),
    });
    const writes = [
      (data: Data) => table.add(data),
      (data: Data) =>
        table.mergeInsert("id").whenNotMatchedInsertAll().execute(data),
    ];
    for (const write of writes) {
      await expect(write(records)).rejects.toThrow(
        "Found field not in schema: subtitle at row 1",
      );
      await expect(write(nested)).rejects.toThrow(
        "Found field not in schema: info.pages at row 0",
      );
      await expect(write(arrow)).rejects.toThrow(
        "Found field not in schema: subtitle",
      );
    }
    expect(await table.countRows()).toBe(0);

    // An undefined value is the same as a column that is left out.
    await table.add([{ id: 1, text: "hello", subtitle: undefined }]);
    expect(await table.countRows()).toBe(1);
  });

  it("createTable with LanceSchema preserves omitted nested struct fields and rejects unknown Arrow columns", async () => {
    @register()
    class CreateTableLengthEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 1;
      }
      embeddingDataType() {
        return new Float32();
      }
      async computeSourceEmbeddings(texts: string[]) {
        return Array.from(texts, (text) => [text.length]);
      }
    }
    const func = new CreateTableLengthEmbedding();
    const db = await connect(tmpDir.name);
    const metaType = new Struct([
      new Field("a", new Int32(), true),
      new Field("b", new Utf8(), true),
    ]);
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
      meta: metaType,
    });

    // Omitted nested struct fields in initial JS records must be preserved in schema
    const table = await db.createTable(
      "create_nested_struct",
      [{ id: 1, text: "hello", meta: { a: 1 } }],
      { schema },
    );
    const createdSchema = await table.schema();
    const metaField = createdSchema.fields.find((f) => f.name === "meta");
    expect(metaField).toBeDefined();
    expect(
      (metaField!.type as Struct).children.map((child) => child.name),
    ).toEqual(["a", "b"]);
    await table.add([{ id: 2, text: "hi", meta: { a: 2, b: "present" } }]);
    const rows = (await table.query().toArray()).sort((x, y) => x.id - y.id);
    expect(rows[0].meta.a).toBe(1);
    expect(rows[0].meta.b).toBeNull();
    expect(rows[1].meta.a).toBe(2);
    expect(rows[1].meta.b).toBe("present");

    // Arrow Table with an unknown column must be rejected rather than silently dropped
    const arrowWithExtra = new Table({
      id: pinnedVectorFromArray([1], new Int32()),
      text: pinnedVectorFromArray(["hello"], new Utf8()),
      subtitle: pinnedVectorFromArray(["extra"], new Utf8()),
    });
    await expect(
      db.createTable("create_unknown_arrow", arrowWithExtra, { schema }),
    ).rejects.toThrow("Found field not in schema: subtitle");

    // JS records with unknown top-level or nested struct fields must also be rejected
    await expect(
      db.createTable(
        "create_unknown_record",
        [{ id: 1, text: "hello", subtitle: "extra" }],
        { schema },
      ),
    ).rejects.toThrow("Found field not in schema: subtitle at row 0");
    await expect(
      db.createTable(
        "create_unknown_nested",
        [{ id: 1, text: "hello", meta: { a: 1, extra: 2 } }],
        { schema },
      ),
    ).rejects.toThrow("Found field not in schema: meta.extra at row 0");
  });

  it("should error when appending to a table with an unregistered embedding function", async () => {
    @register("mock")
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }
    const func = getRegistry().get<MockEmbeddingFunction>("mock")!.create();

    const schema = LanceSchema({
      id: new Float64(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });

    const db = await connect(tmpDir.name);
    await db.createTable(
      "test",
      [
        { id: 1, text: "hello" },
        { id: 2, text: "world" },
      ],
      {
        schema,
      },
    );

    getRegistry().reset();
    const db2 = await connect(tmpDir.name);

    const tbl = await db2.openTable("test");

    expect(tbl.add([{ id: 3, text: "hello" }])).rejects.toThrow(
      `Function "mock" not found in registry`,
    );
  });

  testOpenAIInteg("propagates variables through all methods", async () => {
    delete process.env.OPENAI_API_KEY;
    const registry = embedding.getRegistry();
    registry.setVar("openai_api_key", "sk-...");
    const func = registry.get("openai")?.create({
      model: "text-embedding-ada-002",
      apiKey: "$var:openai_api_key",
    }) as EmbeddingFunction;

    const db = await connect("memory://");
    const wordsSchema = LanceSchema({
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const tbl = await db.createEmptyTable("words", wordsSchema, {
      mode: "overwrite",
    });
    await tbl.add([{ text: "hello world" }, { text: "goodbye world" }]);

    const query = "greetings";
    const actual = (await tbl.search(query).limit(1).toArray())[0];
    expect(actual).toHaveProperty("text");
  });

  it("should handle undefined vector field with embedding function correctly", async () => {
    @register("undefined_test")
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }
    const func = getRegistry()
      .get<MockEmbeddingFunction>("undefined_test")!
      .create();
    const schema = new Schema([
      new Field("text", new Utf8(), true),
      new Field(
        "vector",
        new FixedSizeList(3, new Field("item", new Float32(), true)),
        true,
      ),
    ]);

    const db = await connect(tmpDir.name);
    const table = await db.createEmptyTable("test_undefined", schema, {
      embeddingFunction: {
        function: func,
        sourceColumn: "text",
        vectorColumn: "vector",
      },
    });

    // Test that undefined, null, and omitted vector fields all work
    await table.add([{ text: "test1", vector: undefined }]);
    await table.add([{ text: "test2", vector: null }]);
    await table.add([{ text: "test3" }]);

    const rows = await table.query().toArray();
    expect(rows.length).toBe(3);

    // All rows should have vectors computed by the embedding function
    for (const row of rows) {
      expect(row.vector).toBeDefined();
      expect(JSON.parse(JSON.stringify(row.vector))).toEqual([1, 2, 3]);
    }
  });

  it("should store a null vector when the function returns null", async () => {
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 2;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map((text) =>
          text === null ? null : [text.length, 1],
        ) as number[][];
      }
    }
    const embeddingFunction = {
      function: new MockEmbeddingFunction(),
      sourceColumn: "text",
    };
    const schema = new Schema([
      new Field("text", new Utf8(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
    ]);
    const vectorsOf = async (data: { text: string | null }[]) => {
      const table = await convertToTable(data, embeddingFunction, { schema });
      return table.toArray().map((row) => row.vector && [...row.vector]);
    };

    // The dimension must not depend on the first row having an embedding.
    expect(await vectorsOf([{ text: null }, { text: "abc" }])).toEqual([
      null,
      [3, 1],
    ]);
    expect(await vectorsOf([{ text: null }])).toEqual([null]);
  });

  test.each([new Float16(), new Float32(), new Float64()])(
    "should be able to provide manual embeddings with multiple float datatype",
    async (floatType) => {
      class MockEmbeddingFunction extends EmbeddingFunction<string> {
        ndims() {
          return 3;
        }
        embeddingDataType(): Float {
          return floatType;
        }
        async computeQueryEmbeddings(_data: string) {
          return [1, 2, 3];
        }
        async computeSourceEmbeddings(data: string[]) {
          return Array.from({ length: data.length }).fill([
            1, 2, 3,
          ]) as number[][];
        }
      }
      const data = [{ text: "hello" }, { text: "hello world" }];

      const schema = new Schema([
        new Field("vector", new FixedSizeList(3, new Field("item", floatType))),
        new Field("text", new Utf8()),
      ]);
      const func = new MockEmbeddingFunction();

      const name = "test";
      const db = await connect(tmpDir.name);

      const table = await db.createTable(name, data, {
        schema,
        embeddingFunction: {
          sourceColumn: "text",
          function: func,
        },
      });
      const res = await table.query().toArray();

      expect([...res[0].vector]).toEqual([1, 2, 3]);
    },
  );

  test.each([new Float16(), new Float32(), new Float64()])(
    "should be able to provide auto embeddings with multiple float datatypes",
    async (floatType) => {
      @register("test1")
      class MockEmbeddingFunctionWithoutNDims extends EmbeddingFunction<string> {
        embeddingDataType(): Float {
          return floatType;
        }
        async computeQueryEmbeddings(_data: string) {
          return [1, 2, 3];
        }
        async computeSourceEmbeddings(data: string[]) {
          return Array.from({ length: data.length }).fill([
            1, 2, 3,
          ]) as number[][];
        }
      }
      @register("test")
      class MockEmbeddingFunction extends EmbeddingFunction<string> {
        ndims() {
          return 3;
        }
        embeddingDataType(): Float {
          return floatType;
        }
        async computeQueryEmbeddings(_data: string) {
          return [1, 2, 3];
        }
        async computeSourceEmbeddings(data: string[]) {
          return Array.from({ length: data.length }).fill([
            1, 2, 3,
          ]) as number[][];
        }
      }
      const func = getRegistry().get<MockEmbeddingFunction>("test")!.create();
      const func2 = getRegistry()
        .get<MockEmbeddingFunctionWithoutNDims>("test1")!
        .create();

      const schema = LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(floatType),
      });

      const schema2 = LanceSchema({
        text: func2.sourceField(new Utf8()),
        vector: func2.vectorField({ datatype: floatType, dims: 3 }),
      });
      const schema3 = LanceSchema({
        text: func2.sourceField(new Utf8()),
        vector: func.vectorField({
          datatype: new FixedSizeList(3, new Field("item", floatType, true)),
          dims: 3,
        }),
      });

      const expectedSchema = new Schema([
        new Field("text", new Utf8(), true),
        new Field(
          "vector",
          new FixedSizeList(3, new Field("item", floatType, true)),
          true,
        ),
      ]);
      const stringSchema = JSON.stringify(schema, null, 2);
      const stringSchema2 = JSON.stringify(schema2, null, 2);
      const stringSchema3 = JSON.stringify(schema3, null, 2);
      const stringExpectedSchema = JSON.stringify(expectedSchema, null, 2);

      expect(stringSchema).toEqual(stringExpectedSchema);
      expect(stringSchema2).toEqual(stringExpectedSchema);
      expect(stringSchema3).toEqual(stringExpectedSchema);
    },
  );
  test("vectorField accepts partial FieldOptions without datatype", async () => {
    class MockWithNdims extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }

    class MockWithoutNdims extends EmbeddingFunction<string> {
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }

    const withNdims = new MockWithNdims();
    const withoutNdims = new MockWithoutNdims();
    const expectedVectorType = new FixedSizeList(
      3,
      new Field("item", new Float32(), true),
    );

    const [dimsOnlyType] = withoutNdims.vectorField({ dims: 3 });
    expect(dimsOnlyType).toEqual(expectedVectorType);

    const [undefinedDatatypeType] = withoutNdims.vectorField({
      datatype: undefined,
      dims: 3,
    });
    expect(undefinedDatatypeType).toEqual(expectedVectorType);

    const [emptyOptsType] = withNdims.vectorField({});
    expect(emptyOptsType).toEqual(expectedVectorType);

    // Structural Partial<FieldOptions> compatibility: extra keys and class instances.
    const optsWithExtraKey = {
      datatype: new Float32(),
      dims: 3,
      name: "embedding",
    };
    const [extraKeyType] = withoutNdims.vectorField(optsWithExtraKey);
    expect(extraKeyType).toEqual(expectedVectorType);

    const dimsWithExtraKey = { dims: 3, name: "embedding" };
    const [dimsExtraKeyType] = withoutNdims.vectorField(dimsWithExtraKey);
    expect(dimsExtraKeyType).toEqual(expectedVectorType);

    class CustomFieldOptions {
      datatype = new Float32();
      dims = 3;
    }
    const [classOptsType] = withoutNdims.vectorField(new CustomFieldOptions());
    expect(classOptsType).toEqual(expectedVectorType);

    expect(() => withoutNdims.vectorField({})).toThrow(
      "ndims is required for vector field",
    );

    // Non-FieldOptions objects and null are still rejected clearly instead of throwing
    // an internal `in`-operator TypeError.
    expect(() =>
      // biome-ignore lint/suspicious/noExplicitAny: runtime validation test
      withNdims.vectorField({ unexpected: true } as any),
    ).toThrow("Expected a Type to have a typeId property");
    expect(() =>
      // biome-ignore lint/suspicious/noExplicitAny: runtime validation test
      withNdims.vectorField([] as any),
    ).toThrow("Expected a Type to have a typeId property");
    expect(() =>
      // biome-ignore lint/suspicious/noExplicitAny: runtime validation test
      withNdims.vectorField(new Date() as any),
    ).toThrow("Expected a Type to have a typeId property");
    expect(() =>
      // biome-ignore lint/suspicious/noExplicitAny: runtime validation test
      withNdims.vectorField(null as any),
    ).toThrow("Expected a Type but object was null/undefined");
    expect(() =>
      // biome-ignore lint/suspicious/noExplicitAny: runtime validation test
      withNdims.sourceField(null as any),
    ).toThrow("Datatype is required");

    // End-to-end table creation via LanceSchema with `{ dims: 3 }`.
    const schema = LanceSchema({
      text: withoutNdims.sourceField(new Utf8()),
      vector: withoutNdims.vectorField({ dims: 3 }),
    });
    expect(schema.fields[1].type).toEqual(expectedVectorType);
  });
  test("parses one function writing several vector columns", async () => {
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeQueryEmbeddings(_data: string) {
        return [1, 2, 3];
      }
      async computeSourceEmbeddings(data: string[]) {
        return Array.from({ length: data.length }).fill([
          1, 2, 3,
        ]) as number[][];
      }
    }
    const registry = getRegistry();
    registry.register("multi_output_mock")(MockEmbeddingFunction);

    // A materialized view can project one source vector column under two
    // names, so a table's configuration names the same function twice.
    const parsed = await registry.parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "multi_output_mock",
              sourceColumn: "text",
              vectorColumn: "vector_a",
              model: {},
            },
            {
              name: "multi_output_mock",
              sourceColumn: "text",
              vectorColumn: "vector_b",
              model: {},
            },
          ]),
        ],
      ]),
    );

    expect(
      [...parsed.values()].map(({ vectorColumn }) => vectorColumn).sort(),
    ).toEqual(["vector_a", "vector_b"]);
  });

  test("LanceSchema preserves multiple vector columns and pairs multi-source columns for one function", async () => {
    @register("lanceschema_multi_col_mock")
    class MultiColEmbedding extends EmbeddingFunction<string> {
      ndims() {
        return 2;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map((text) => [text.length, 1]);
      }
    }

    const func = new MultiColEmbedding();

    // One source feeding two vector columns
    const oneSourceSchema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
      vector2: func.vectorField({ datatype: new Float32(), dims: 2 }),
    });
    const oneSourceMeta = JSON.parse(
      oneSourceSchema.metadata.get("embedding_functions")!,
    );
    expect(oneSourceMeta).toHaveLength(2);
    expect(
      oneSourceMeta.map((m: { sourceColumn: string; vectorColumn: string }) => [
        m.sourceColumn,
        m.vectorColumn,
      ]),
    ).toEqual([
      ["text", "vector"],
      ["text", "vector2"],
    ]);

    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const db = await connect(tmpDir.name);
      const tbl = await db.createTable(
        "multi_vec",
        [{ id: 1, text: "hello" }],
        { schema: oneSourceSchema },
      );
      await tbl.add([{ id: 2, text: "hi" }]);
      const rows = (await tbl.query().toArray()).sort((a, b) => a.id - b.id);
      expect(Array.from(rows[0].vector)).toEqual([5, 1]);
      expect(Array.from(rows[0].vector2)).toEqual([5, 1]);
      expect(Array.from(rows[1].vector)).toEqual([2, 1]);
      expect(Array.from(rows[1].vector2)).toEqual([2, 1]);

      // Two sources paired with two vectors in declaration order
      const pairedSchema = LanceSchema({
        title: func.sourceField(new Utf8()),
        body: func.sourceField(new Utf8()),
        titleVec: func.vectorField(),
        bodyVec: func.vectorField(),
      });
      const pairedTbl = await db.createTable(
        "paired_vecs",
        [{ title: "abc", body: "abcdefg" }],
        { schema: pairedSchema },
      );
      const [pairedRow] = await pairedTbl.query().toArray();
      expect(Array.from(pairedRow.titleVec)).toEqual([3, 1]);
      expect(Array.from(pairedRow.bodyVec)).toEqual([7, 1]);
    } finally {
      tmpDir.removeCallback();
    }

    // Ambiguous multi-source with mismatched vector count raises an error
    expect(() =>
      LanceSchema({
        title: func.sourceField(new Utf8()),
        body: func.sourceField(new Utf8()),
        vector: func.vectorField(),
      }),
    ).toThrow(/multiple source columns.*title, body/);
  });

  describe("provider vector boundary regressions", () => {
    type Mode = "dense" | "missingRow" | "sparseRow" | "missingElement";
    let mode: Mode = "dense";

    const oracleTypeErrorMessage = (rows: unknown[]): string => {
      const type = new FixedSizeList(2, new Field("item", new Float32(), true));
      try {
        pinnedVectorFromArray([...rows, [0, 0]], type);
      } catch (err) {
        expect(err).toBeInstanceOf(TypeError);
        return (err as Error).message;
      }
      throw new Error("Expected pinned vectorFromArray oracle to throw");
    };

    const makeSwitchableProvider = () => {
      class SwitchableEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType(): Float {
          return new Float32();
        }
        async computeSourceEmbeddings(_values: string[]) {
          if (mode === "dense") {
            return [
              [1, 2],
              [3, 4],
            ];
          }
          if (mode === "missingRow") {
            return [[1, 2], undefined] as unknown as number[][];
          }
          if (mode === "sparseRow") {
            const out = new Array(2);
            out[0] = [1, 2];
            return out as number[][];
          }
          return [
            [1, 2],
            [3, undefined],
          ] as unknown as number[][];
        }
      }
      return SwitchableEmbedding;
    };

    const makeExtraYieldProvider = () => {
      class ExtraYieldEmbedding extends EmbeddingFunction<boolean> {
        ndims() {
          return 2;
        }
        embeddingDataType(): Float {
          return new Float32();
        }
        async computeSourceEmbeddings(values: boolean[]) {
          expect(values.length).toBe(2);
          const out: number[][] = [
            [1, 2],
            [3, 4],
          ];
          out[Symbol.iterator] = function* () {
            yield [1, 2];
            yield [3, 4];
            yield [5, 6];
          };
          return out;
        }
      }
      return ExtraYieldEmbedding;
    };

    it("preserves applyEmbeddings behavior across dense, missing/sparse row, and missing element", async () => {
      const SwitchableEmbedding = makeSwitchableProvider();
      const fn = new SwitchableEmbedding();
      const schema = new Schema([
        new Field("id", new Int32(), false),
        new Field("text", new Utf8(), true),
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          true,
        ),
      ]);
      const config = {
        sourceColumn: "text",
        vectorColumn: "vector",
        function: fn,
      };
      const rows = [
        { id: 1, text: "a" },
        { id: 2, text: "b" },
      ];

      mode = "dense";
      const dense = await convertToTable(rows, config, { schema });
      expect(dense.getChild("vector")!.nullCount).toBe(0);

      for (const badMode of ["missingRow", "sparseRow"] as const) {
        mode = badMode;
        const sample =
          badMode === "missingRow"
            ? [[1, 2], undefined]
            : (() => {
                const a = new Array(2);
                a[0] = [1, 2];
                return a;
              })();
        const expectedMsg = oracleTypeErrorMessage(sample);
        let caught: unknown;
        try {
          await convertToTable(rows, config, { schema });
        } catch (err) {
          caught = err;
        }
        expect(caught).toBeInstanceOf(TypeError);
        expect((caught as Error).message).toBe(expectedMsg);
      }

      mode = "missingElement";
      const missingElem = await convertToTable(rows, config, { schema });
      const vec = missingElem.getChild("vector")!;
      expect(vec.nullCount).toBe(0);
      expect(vec.data[0].children[0].nullCount).toBe(0);
      expect(Number.isNaN(vec.get(1)!.get(1))).toBe(true);
    });

    it("preserves applyEmbeddingsFromMetadata behavior across dense, missing/sparse row, and missing element", async () => {
      const SwitchableEmbedding = makeSwitchableProvider();
      getRegistry().register("switchable_meta_embed")(SwitchableEmbedding);
      const fn = new SwitchableEmbedding();
      const schema = LanceSchema({
        id: new Int32(),
        text: fn.sourceField(new Utf8()),
        vector: fn.vectorField(),
      });
      expect(schema.fields.find((f) => f.name === "vector")!.nullable).toBe(
        true,
      );
      const rows = [
        { id: 1, text: "a" },
        { id: 2, text: "b" },
      ];

      mode = "dense";
      const denseBuf = await fromDataToBuffer(rows, undefined, schema);
      const dense = tableFromIPC(denseBuf);
      expect(dense.getChild("vector")!.nullCount).toBe(0);

      for (const badMode of ["missingRow", "sparseRow"] as const) {
        mode = badMode;
        const sample =
          badMode === "missingRow"
            ? [[1, 2], undefined]
            : (() => {
                const a = new Array(2);
                a[0] = [1, 2];
                return a;
              })();
        const expectedMsg = oracleTypeErrorMessage(sample);
        let caught: unknown;
        try {
          await fromDataToBuffer(rows, undefined, schema);
        } catch (err) {
          caught = err;
        }
        expect(caught).toBeInstanceOf(TypeError);
        expect((caught as Error).message).toBe(expectedMsg);
      }

      mode = "missingElement";
      const missingBuf = await fromDataToBuffer(rows, undefined, schema);
      const missing = tableFromIPC(missingBuf);
      const vec = missing.getChild("vector")!;
      expect(vec.nullCount).toBe(0);
      expect(vec.data[0].children[0].nullCount).toBe(0);
      expect(Number.isNaN(vec.get(1)!.get(1))).toBe(true);
    });

    it("clips provider arrays to data.length across applyEmbeddings, metadata, and createTable", async () => {
      const ExtraYieldEmbedding = makeExtraYieldProvider();
      getRegistry().register("extra_yield_embed")(ExtraYieldEmbedding);
      const fn = new ExtraYieldEmbedding();
      const rows = [
        { id: 1, flag: true },
        { id: 2, flag: false },
      ];

      const schema = new Schema([
        new Field("id", new Int32(), false),
        new Field("flag", new Bool(), true),
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          true,
        ),
      ]);
      const config = {
        sourceColumn: "flag",
        vectorColumn: "vector",
        function: fn,
      };

      const checkNoExtraRow = (tbl: Table) => {
        expect(tbl.numRows).toBe(2);
        const flagCol = tbl.getChild("flag")!;
        const vecCol = tbl.getChild("vector")!;
        for (let i = 0; i < tbl.numRows; i++) {
          expect(flagCol.get(i) === null && vecCol.get(i) !== null).toBe(false);
        }
      };

      // 1. applyEmbeddings via convertToTable
      const tbl1 = await convertToTable(rows, config, { schema });
      checkNoExtraRow(tbl1);

      // 2. applyEmbeddingsFromMetadata via fromDataToBuffer
      const metaSchema = LanceSchema({
        id: new Int32(),
        flag: fn.sourceField(new Bool()),
        vector: fn.vectorField(),
      });
      const buf2 = await fromDataToBuffer(rows, undefined, metaSchema);
      checkNoExtraRow(tableFromIPC(buf2));

      // 3. End-to-end Embedded createTable
      const db = await connect(tmpDir.name);
      const table = await db.createTable("extra_yield", rows, {
        embeddingFunction: config,
      });
      expect(await table.countRows()).toBe(2);
      const stored = await table.query().toArray();
      expect(stored).toHaveLength(2);
      for (const row of stored) {
        expect(row.flag === null && row.vector !== null).toBe(false);
      }
      table.close();
      db.close();
    });

    it("rejects missingRow and missingElement end-to-end on Embedded add without changing table state", async () => {
      const SwitchableEmbedding = makeSwitchableProvider();
      getRegistry().register("switchable_e2e_embed")(SwitchableEmbedding);
      const fn = new SwitchableEmbedding();
      const schema = LanceSchema({
        id: new Int32(),
        text: fn.sourceField(new Utf8()),
        vector: fn.vectorField(),
      });

      const db = await connect(tmpDir.name);
      mode = "dense";
      const table = await db.createTable(
        "embed_e2e",
        [
          { id: 1, text: "init1" },
          { id: 2, text: "init2" },
        ],
        { schema },
      );
      const versionBefore = await table.version();
      const countBefore = await table.countRows();

      mode = "missingRow";
      const expectedMissingRowMsg = oracleTypeErrorMessage([[1, 2], undefined]);
      let caughtMissingRow: unknown;
      try {
        await table.add([
          { id: 3, text: "a" },
          { id: 4, text: "b" },
        ]);
      } catch (err) {
        caughtMissingRow = err;
      }
      expect(caughtMissingRow).toBeInstanceOf(TypeError);
      expect((caughtMissingRow as Error).message).toBe(expectedMissingRowMsg);
      expect(await table.version()).toBe(versionBefore);
      expect(await table.countRows()).toBe(countBefore);

      mode = "missingElement";
      await expect(
        table.add([
          { id: 3, text: "a" },
          { id: 4, text: "b" },
        ]),
      ).rejects.toThrow("Vector column contains NaN or null values");
      expect(await table.version()).toBe(versionBefore);
      expect(await table.countRows()).toBe(countBefore);

      table.close();
      db.close();
    });
  });

  describe("empty input embedding", () => {
    it("embedNonNullTexts returns [] without invoking embed for empty input", async () => {
      const spy = jest.fn(async () => {
        throw new Error("embed should not be called for empty input");
      });

      await expect(embedNonNullTexts([], spy)).resolves.toEqual([]);
      expect(spy).not.toHaveBeenCalled();
    });
  });

  describe("vectorField default datatype", () => {
    it("honors embeddingDataType() for no-arg and dims-only vectorField calls", () => {
      class Float16Embedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }

        embeddingDataType() {
          return new Float16();
        }

        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [1, 2]);
        }
      }

      class DynamicDimsFloat64Embedding extends EmbeddingFunction<string> {
        embeddingDataType() {
          return new Float64();
        }

        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [16777217, 1]);
        }
      }

      const f16 = new Float16Embedding();
      const [defaultF16Type] = f16.vectorField();
      expect(defaultF16Type).toBeInstanceOf(FixedSizeList);
      expect((defaultF16Type as FixedSizeList).listSize).toBe(2);
      expect((defaultF16Type as FixedSizeList).valueType).toBeInstanceOf(
        Float16,
      );

      // Explicit datatype still overrides embeddingDataType().
      const [overrideDirect] = f16.vectorField(new Float64());
      expect((overrideDirect as FixedSizeList).valueType).toBeInstanceOf(
        Float64,
      );
      const [overrideOpts] = f16.vectorField({ datatype: new Float32() });
      expect((overrideOpts as FixedSizeList).valueType).toBeInstanceOf(Float32);

      // Options with only `{ dims }` should also honor embeddingDataType().
      const f64 = new DynamicDimsFloat64Embedding();
      const [dimsOnlyType] = f64.vectorField({ dims: 3 });
      expect(dimsOnlyType).toBeInstanceOf(FixedSizeList);
      expect((dimsOnlyType as FixedSizeList).listSize).toBe(3);
      expect((dimsOnlyType as FixedSizeList).valueType).toBeInstanceOf(Float64);

      const [dimsWithOverride] = f64.vectorField({
        dims: 3,
        datatype: new Float16(),
      });
      expect((dimsWithOverride as FixedSizeList).valueType).toBeInstanceOf(
        Float16,
      );
    });

    it("preserves Float64 embeddingDataType precision through LanceSchema and createTable", async () => {
      @register("float64_default_vector_field_embed")
      class Float64DefaultEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }

        embeddingDataType() {
          return new Float64();
        }

        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [16777217, 1]);
        }
      }

      const fn = new Float64DefaultEmbedding();
      const schema = LanceSchema({
        text: fn.sourceField(new Utf8()),
        vector: fn.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable("f64_default_vec", [{ text: "hi" }], {
        schema,
      });

      const storedSchema = await table.schema();
      const vecType = storedSchema.fields.find((f) => f.name === "vector")
        ?.type as FixedSizeList;
      expect(vecType).toBeInstanceOf(FixedSizeList);
      expect(vecType.valueType.toString()).toBe("Float64");

      const [row] = await table.query().toArray();
      expect(Array.from(row.vector)).toEqual([16777217, 1]);

      table.close();
      db.close();
    });

    it("prefers explicit dims and skips calling ndims when dims or FixedSizeList is provided", () => {
      let ndimsCalls = 0;

      @register("explicit_dims_precedence_embed")
      class ExplicitDimsEmbedding extends EmbeddingFunction<string> {
        ndims() {
          ndimsCalls += 1;
          return 1536;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [0, 0]);
        }
      }

      @register("throwing_ndims_embed")
      class ThrowingNdimsEmbedding extends EmbeddingFunction<string> {
        ndims(): number {
          throw new Error("ndims should not be called");
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(texts: string[]) {
          return texts.map(() => [0, 0]);
        }
      }

      const fn = new ExplicitDimsEmbedding();
      const [explicitDimsType] = fn.vectorField({ dims: 512 });
      expect((explicitDimsType as FixedSizeList).listSize).toBe(512);
      expect(ndimsCalls).toBe(0);

      const customFsl = new FixedSizeList(
        256,
        new Field("item", new Float32(), true),
      );
      const [directFslType] = fn.vectorField(customFsl);
      expect((directFslType as FixedSizeList).listSize).toBe(256);
      const [optsFslType] = fn.vectorField({ datatype: customFsl });
      expect((optsFslType as FixedSizeList).listSize).toBe(256);
      expect(ndimsCalls).toBe(0);

      // No-arg / datatype-only calls still fall back to ndims().
      const [defaultType] = fn.vectorField();
      expect((defaultType as FixedSizeList).listSize).toBe(1536);
      const [floatType] = fn.vectorField(new Float64());
      expect((floatType as FixedSizeList).listSize).toBe(1536);
      expect(ndimsCalls).toBe(2);

      // Providers whose ndims() throws until initialized or for custom models
      // work when explicit dims or FixedSizeList is supplied.
      const throwing = new ThrowingNdimsEmbedding();
      expect(
        (throwing.vectorField({ dims: 384 })[0] as FixedSizeList).listSize,
      ).toBe(384);
      expect(
        (throwing.vectorField(customFsl)[0] as FixedSizeList).listSize,
      ).toBe(256);
      expect(() => throwing.vectorField()).toThrow(
        "ndims should not be called",
      );
    });

    it("preserves field metadata, nullability, and column order when applying embeddings to an Arrow Table", async () => {
      @register("schema_preserve_embed")
      class SchemaPreserveEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 2;
        }
        embeddingDataType() {
          return new Float32();
        }
        async computeSourceEmbeddings(texts: string[]) {
          return texts.map((t) => [t.length, 1]);
        }
      }

      const fn = new SchemaPreserveEmbedding();
      const inputSchema = new Schema([
        new Field(
          "text",
          new Utf8(),
          false,
          new Map([["lancedb:description", "source text"]]),
        ),
        new Field("1", new Int32(), false),
        blob("payload"),
        new Field(
          "meta",
          new Utf8(),
          true,
          new Map([["ARROW:extension:name", "lance.json"]]),
        ),
      ]);

      const inputTable = makeArrowTable(
        [
          {
            text: "hello",
            "1": 42,
            payload: Buffer.from("blob-bytes"),
            meta: JSON.stringify({ kind: "doc" }),
          },
        ],
        { schema: inputSchema },
      );

      const db = await connect(tmpDir.name);

      // 1) Missing vector column (computed by embedding function)
      const tbl = await db.createTable("computed_vec", inputTable, {
        embeddingFunction: { sourceColumn: "text", function: fn },
      });
      expect(await tbl.blobColumns()).toEqual(["payload"]);
      const schema = await tbl.schema();
      expect(schema.fields.map((f) => f.name)).toEqual([
        "text",
        "1",
        "payload",
        "meta",
        "vector",
      ]);
      expect(schema.fields[0].nullable).toBe(false);
      expect(schema.fields[0].metadata.get("lancedb:description")).toBe(
        "source text",
      );
      expect(schema.fields[1].nullable).toBe(false);
      expect(schema.fields[3].metadata.get("ARROW:extension:name")).toBe(
        "lance.json",
      );
      const rows = await tbl
        .query()
        .toArray({ blobMode: "bytes", parseJson: true });
      expect(rows[0]["1"]).toBe(42);
      expect(Buffer.from(rows[0].payload as Uint8Array)).toEqual(
        Buffer.from("blob-bytes"),
      );
      expect(rows[0].meta).toEqual({ kind: "doc" });
      expect(Array.from(rows[0].vector as Iterable<number>)).toEqual([5, 1]);

      // 2) Already-populated vector column (existingColumn.nullCount === 0)
      const prePopulatedSchema = new Schema([
        ...inputSchema.fields,
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32(), true)),
          false,
          new Map([["custom:vec", "yes"]]),
        ),
      ]);
      const prePopulated = makeArrowTable(
        [
          {
            text: "world",
            "1": 7,
            payload: Buffer.from("pre-bytes"),
            meta: JSON.stringify({ ok: true }),
            vector: [9, 8],
          },
        ],
        { schema: prePopulatedSchema },
      );
      const tblPop = await db.createTable("prepopulated_vec", prePopulated, {
        embeddingFunction: { sourceColumn: "text", function: fn },
      });
      expect(await tblPop.blobColumns()).toEqual(["payload"]);
      const popSchema = await tblPop.schema();
      expect(popSchema.fields.map((f) => f.name)).toEqual([
        "text",
        "1",
        "payload",
        "meta",
        "vector",
      ]);
      expect(popSchema.fields[0].nullable).toBe(false);
      expect(popSchema.fields[4].nullable).toBe(false);
      expect(popSchema.fields[4].metadata.get("custom:vec")).toBe("yes");

      // 3) Empty Arrow table without vector column
      const emptyInput = makeArrowTable([], { schema: inputSchema });
      const tblEmpty = await db.createTable("empty_vec", emptyInput, {
        embeddingFunction: { sourceColumn: "text", function: fn },
      });
      expect(await tblEmpty.blobColumns()).toEqual(["payload"]);
      const emptySchema = await tblEmpty.schema();
      expect(emptySchema.fields.map((f) => f.name)).toEqual([
        "text",
        "1",
        "payload",
        "meta",
        "vector",
      ]);
      expect(emptySchema.fields[0].nullable).toBe(false);
      expect(emptySchema.fields[0].metadata.get("lancedb:description")).toBe(
        "source text",
      );
      expect(emptySchema.fields[3].metadata.get("ARROW:extension:name")).toBe(
        "lance.json",
      );
    });
  });
});

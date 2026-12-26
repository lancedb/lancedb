// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Table, tableFromArrays, vectorFromArray } from "apache-arrow";
import * as tmp from "tmp";
import { connect } from "../lancedb";
import {
  Field,
  type Float,
  Float32,
  Float64,
  Int32,
  Utf8,
  newVectorType,
} from "../lancedb/arrow";
import {
  EmbeddingFunction,
  LanceSchema,
  UntrustedEmbeddingConfigError,
  parseEmbeddingMetadata,
} from "../lancedb/embedding";
import { getRegistry, register } from "../lancedb/embedding/registry";

describe("LanceSchema vector target bindings", () => {
  afterEach(() => {
    getRegistry().reset();
  });

  function createMockFunctions() {
    @register("mock_schema_binding_a")
    class MockEmbeddingA extends EmbeddingFunction<string> {
      ndims(): number {
        return 2;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
        return data.map((text) => [text.length, 1]);
      }
    }

    @register("mock_schema_binding_b")
    class MockEmbeddingB extends EmbeddingFunction<string> {
      ndims(): number {
        return 3;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
        return data.map((text) => [text.length, 2, 3]);
      }
    }

    return {
      funcA: new MockEmbeddingA(),
      funcB: new MockEmbeddingB(),
    };
  }

  it("defaults a single source binding without vectorField to 'vector'", () => {
    const { funcA } = createMockFunctions();
    const schema = LanceSchema({
      id: new Int32(),
      text: funcA.sourceField(new Utf8()),
    });

    const entries = parseEmbeddingMetadata(
      schema.metadata.get("embedding_functions")!,
    );
    expect(entries).toHaveLength(1);
    expect(entries[0]).toMatchObject({
      name: "mock_schema_binding_a",
      sourceColumn: "text",
      vectorColumn: "vector",
    });
  });

  it("creates the default vector column from rows alongside an explicit binding", async () => {
    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(dir.name);
    try {
      const { funcA, funcB } = createMockFunctions();
      const schema = LanceSchema({
        id: new Int32(),
        text: funcA.sourceField(new Utf8()),
        other: funcB.sourceField(new Utf8()),
        otherVector: funcB.vectorField(),
      });
      const table = await db.createTable(
        "docs",
        [
          { id: 1, text: "cached", other: "a", vector: [42, 3] },
          { id: 2, text: "fresh", other: "bb" },
        ],
        { schema },
      );
      const fields = (await table.schema()).fields;
      expect(fields.map((field) => field.name)).toEqual([
        "id",
        "text",
        "other",
        "otherVector",
        "vector",
      ]);
      expect(fields[4]).toMatchObject({
        nullable: true,
        type: newVectorType(2, new Float32()),
      });
      const rows = (await table.query().toArray()).sort((a, b) => a.id - b.id);
      expect(rows.map((row) => Array.from(row.vector))).toEqual([
        [42, 3],
        [5, 1],
      ]);
      expect(rows.map((row) => Array.from(row.otherVector))).toEqual([
        [1, 2, 3],
        [2, 2, 3],
      ]);
    } finally {
      db.close();
      dir.removeCallback();
    }
  });

  it("uses supplied Arrow vectors to infer width and reuses the embedding function", async () => {
    let initialized = 0;
    @register("mock_schema_binding_unknown_width")
    class UnknownWidthEmbedding extends EmbeddingFunction<string> {
      async init(): Promise<void> {
        initialized++;
      }
      embeddingDataType(): Float {
        return new Float32();
      }
      async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
        return data.map((text) => [text.length, 1]);
      }
    }

    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(dir.name);
    try {
      await db.createTable("docs", [{ old: true }]);
      const schema = LanceSchema({
        text: new UnknownWidthEmbedding().sourceField(new Utf8()),
      });
      const options = { mode: "overwrite", schema } as const;
      await expect(
        db.createTable(
          "docs",
          tableFromArrays({
            text: ["hello"],
            vector: [[1, 2]],
            extra: ["bad"],
          }),
          options,
        ),
      ).rejects.toThrow("Found field not in schema: extra");
      await expect(
        db.createTable(
          "docs",
          tableFromArrays({ vector: [[1, 2], null] }),
          options,
        ),
      ).rejects.toThrow("source column 'text' was not present");
      await expect(
        db.createTable("docs", tableFromArrays({ text: ["fresh"] }), options),
      ).rejects.toMatchObject({
        name: "TypeError",
        message: expect.stringMatching(/dimensions.*vector.*vectorField/),
      });
      initialized = 0;
      for (const supplied of [null, [17, 2]]) {
        const input = tableFromArrays({
          text: ["cached", "fresh"],
          vector: [[42, 3], supplied],
        });
        const table = await db.createTable("docs", input, options);
        expect(String((await table.schema()).fields[1].type)).toBe(
          supplied
            ? String(input.schema.fields[1].type)
            : "FixedSizeList[2]<Float32>",
        );
        const rows = await table.query().toArray();
        const vectors = Object.fromEntries(
          rows.map((row) => [row.text, Array.from(row.vector)]),
        );
        expect(vectors).toEqual({ cached: [42, 3], fresh: supplied ?? [5, 1] });
      }
      const fixedType = newVectorType(2, new Float64());
      for (const first of [[16777217, 3], null]) {
        const input = new Table({
          text: vectorFromArray(["cached", "fresh"], new Utf8()),
          vector: vectorFromArray([first, null], fixedType),
        });
        const table = await db.createTable("docs", input, options);
        expect((await table.schema()).fields[1].type).toEqual(
          first ? fixedType : newVectorType(2, new Float32()),
        );
        const rows = await table.query().toArray();
        expect(
          Object.fromEntries(
            rows.map((row) => [row.text, Array.from(row.vector)]),
          ),
        ).toEqual({ cached: first ?? [6, 1], fresh: [5, 1] });
      }
      expect(initialized).toBe(4);
    } finally {
      db.close();
      dir.removeCallback();
    }
  });

  it("requires approval to infer a vector field from stored embedding metadata", async () => {
    const initialize = jest.fn();
    class ExternalEmbedding extends EmbeddingFunction<string> {
      async init(): Promise<void> {
        initialize();
      }
      ndims(): number {
        return 2;
      }
      embeddingDataType(): Float {
        return new Float64();
      }
      async computeSourceEmbeddings(): Promise<number[][]> {
        throw new Error("An unapproved function must never run");
      }
    }

    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(dir.name);
    try {
      register("stored_schema_binding")(ExternalEmbedding);
      const original = await db.createEmptyTable(
        "original",
        LanceSchema({ text: new ExternalEmbedding().sourceField(new Utf8()) }),
      );
      getRegistry().reset();
      register("stored_schema_binding")(ExternalEmbedding);
      const schema = await original.schema();
      const empty = await db.createTable("empty", [], { schema });
      expect((await empty.schema()).fields.map((field) => field.name)).toEqual([
        "text",
      ]);
      for (const row of [
        { text: "hello" },
        { text: "hello", vector: [1, 2] },
      ]) {
        await expect(db.createTable("docs", [row], { schema })).rejects.toThrow(
          UntrustedEmbeddingConfigError,
        );
      }
      expect(initialize).not.toHaveBeenCalled();
    } finally {
      db.close();
      dir.removeCallback();
    }
  });

  it("names the missing vector column on write and allows adding it explicitly", async () => {
    const dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(dir.name);
    try {
      const { funcA } = createMockFunctions();
      const schema = LanceSchema({
        id: new Int32(),
        text: funcA.sourceField(new Utf8()),
      });
      const table = await db.createEmptyTable("docs", schema);
      expect((await table.schema()).fields.map((field) => field.name)).toEqual([
        "id",
        "text",
      ]);
      const rows = [{ id: 1, text: "hello" }];
      for (const write of [
        () => table.add(rows),
        () => table.mergeInsert("id").whenNotMatchedInsertAll().execute(rows),
      ]) {
        await expect(write()).rejects.toMatchObject({
          name: "TypeError",
          message: expect.stringMatching(/vector.*vectorField\(\).*addColumns/),
        });
      }

      const float64Vector = newVectorType(2, new Float64());
      await table.addColumns(new Field("vector", float64Vector, true));
      await table.add(rows);
      expect((await table.schema()).fields[2].type).toEqual(float64Vector);
      expect(Array.from((await table.query().toArray())[0].vector)).toEqual([
        5, 1,
      ]);
    } finally {
      db.close();
      dir.removeCallback();
    }
  });

  it("allows a single function with one source field and explicit 'vector' field", () => {
    const { funcA } = createMockFunctions();
    const schema = LanceSchema({
      id: new Int32(),
      text: funcA.sourceField(new Utf8()),
      vector: funcA.vectorField(),
    });

    const entries = parseEmbeddingMetadata(
      schema.metadata.get("embedding_functions")!,
    );
    expect(entries).toHaveLength(1);
    expect(entries[0]).toMatchObject({
      name: "mock_schema_binding_a",
      sourceColumn: "text",
      vectorColumn: "vector",
    });
  });

  it("allows multiple functions with distinct vector targets", () => {
    const { funcA, funcB } = createMockFunctions();

    const explicitSchema = LanceSchema({
      textA: funcA.sourceField(new Utf8()),
      vecA: funcA.vectorField(),
      textB: funcB.sourceField(new Utf8()),
      vecB: funcB.vectorField(),
    });
    const explicitEntries = parseEmbeddingMetadata(
      explicitSchema.metadata.get("embedding_functions")!,
    );
    expect(
      explicitEntries.map((e) => [e.sourceColumn, e.vectorColumn]),
    ).toEqual([
      ["textA", "vecA"],
      ["textB", "vecB"],
    ]);

    const mixedSchema = LanceSchema({
      textA: funcA.sourceField(new Utf8()),
      textB: funcB.sourceField(new Utf8()),
      vecB: funcB.vectorField(),
    });
    const mixedEntries = parseEmbeddingMetadata(
      mixedSchema.metadata.get("embedding_functions")!,
    );
    expect(mixedEntries.map((e) => [e.sourceColumn, e.vectorColumn])).toEqual([
      ["textA", "vector"],
      ["textB", "vecB"],
    ]);
  });

  it("preserves multi-source pairing on one function and rejects mismatched counts", () => {
    const { funcA } = createMockFunctions();

    const pairedSchema = LanceSchema({
      title: funcA.sourceField(new Utf8()),
      body: funcA.sourceField(new Utf8()),
      titleVec: funcA.vectorField(),
      bodyVec: funcA.vectorField(),
    });
    const pairedEntries = parseEmbeddingMetadata(
      pairedSchema.metadata.get("embedding_functions")!,
    );
    expect(pairedEntries.map((e) => [e.sourceColumn, e.vectorColumn])).toEqual([
      ["title", "titleVec"],
      ["body", "bodyVec"],
    ]);

    expect(() =>
      LanceSchema({
        title: funcA.sourceField(new Utf8()),
        body: funcA.sourceField(new Utf8()),
      }),
    ).toThrow(/multiple source columns.*title, body/);
  });

  it("rejects two distinct functions with implicit 'vector' targets", () => {
    const { funcA, funcB } = createMockFunctions();

    expect(() =>
      LanceSchema({
        textA: funcA.sourceField(new Utf8()),
        textB: funcB.sourceField(new Utf8()),
      }),
    ).toThrow(/Multiple embedding configs claim vector column "vector"/);
  });

  it("rejects implicit 'vector' target colliding with explicit 'vector' target", () => {
    const { funcA, funcB } = createMockFunctions();

    expect(() =>
      LanceSchema({
        textA: funcA.sourceField(new Utf8()),
        textB: funcB.sourceField(new Utf8()),
        vector: funcB.vectorField(),
      }),
    ).toThrow(/Multiple embedding configs claim vector column "vector"/);

    expect(() =>
      LanceSchema({
        textB: funcB.sourceField(new Utf8()),
        vector: funcB.vectorField(),
        textA: funcA.sourceField(new Utf8()),
      }),
    ).toThrow(/Multiple embedding configs claim vector column "vector"/);
  });

  it("preserves explicit empty-string vector column alongside 'vector' target", () => {
    const { funcA, funcB } = createMockFunctions();

    const implicitSchema = LanceSchema({
      textA: funcA.sourceField(new Utf8()),
      textB: funcB.sourceField(new Utf8()),
      "": funcB.vectorField(),
    });
    const implicitEntries = parseEmbeddingMetadata(
      implicitSchema.metadata.get("embedding_functions")!,
    );
    expect(
      implicitEntries.map((e) => [e.sourceColumn, e.vectorColumn]),
    ).toEqual([
      ["textA", "vector"],
      ["textB", ""],
    ]);

    const explicitSchema = LanceSchema({
      textA: funcA.sourceField(new Utf8()),
      vector: funcA.vectorField(),
      textB: funcB.sourceField(new Utf8()),
      "": funcB.vectorField(),
    });
    const explicitEntries = parseEmbeddingMetadata(
      explicitSchema.metadata.get("embedding_functions")!,
    );
    expect(
      explicitEntries.map((e) => [e.sourceColumn, e.vectorColumn]),
    ).toEqual([
      ["textA", "vector"],
      ["textB", ""],
    ]);
  });
});

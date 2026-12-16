// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { type Float, Float32, Int32, Utf8 } from "../lancedb/arrow";
import {
  EmbeddingFunction,
  LanceSchema,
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

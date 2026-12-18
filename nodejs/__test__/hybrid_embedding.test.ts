// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";

import { Index, MatchQuery, connect, rerankers } from "../lancedb";
import { Int32, Utf8 } from "../lancedb/arrow";
import { LanceSchema, TextEmbeddingFunction } from "../lancedb/embedding";
import { getRegistry, register } from "../lancedb/embedding/registry";
import type { VectorQuery } from "../lancedb/query";

describe("hybrid search automatic embeddings", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
    getRegistry().reset();
  });

  it("supports automatic query embeddings in hybrid search", async () => {
    @register("hybrid_mock_text_embedding", { safeToRestore: true })
    class HybridMockTextEmbedding extends TextEmbeddingFunction {
      ndims() {
        return 2;
      }
      async generateEmbeddings(texts: string[]) {
        return texts.map((t) =>
          t === "keyword" || t.includes("semantic")
            ? [1, 0]
            : t.includes("keyword")
              ? [0.5, 0.5]
              : [0, 1],
        );
      }
    }
    const func = new HybridMockTextEmbedding();
    const schema = LanceSchema({
      id: new Int32(),
      text: func.sourceField(),
      title: new Utf8(),
      vector: func.vectorField(),
    });
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "hybrid_embed",
      [
        { id: 1, text: "unrelated body", title: "keyword" },
        { id: 2, text: "keyword body", title: "unrelated" },
        { id: 3, text: "semantic match", title: "unrelated" },
      ],
      { schema },
    );
    await table.createIndex("text", { config: Index.fts() });
    await table.createIndex("title", { config: Index.fts() });

    const textRows = await table
      .search("keyword", "hybrid", ["text"])
      .toArray();
    expect(
      textRows.every(
        (r) =>
          typeof r._relevance_score === "number" &&
          typeof r._distance === "number",
      ),
    ).toBe(true);
    expect(textRows.map((r) => r.id)).toEqual([2, 3, 1]);
    expect(
      Object.fromEntries(textRows.map((r) => [r.id, r._score != null])),
    ).toEqual({ 1: false, 2: true, 3: false });

    const titleRows = await table
      .search("keyword", "hybrid", "title")
      .toArray();
    expect(titleRows.map((r) => r.id)).toEqual([1, 3, 2]);
    expect(
      Object.fromEntries(titleRows.map((r) => [r.id, r._score != null])),
    ).toEqual({ 1: true, 2: false, 3: false });

    for (const ftsColumns of [undefined, [] as string[]]) {
      const allFtsRows = await table
        .search("keyword", "hybrid", ftsColumns)
        .toArray();
      expect(
        Object.fromEntries(allFtsRows.map((r) => [r.id, r._score != null])),
      ).toEqual({ 1: true, 2: true, 3: false });
    }

    const rrfRows = await (
      table.search("keyword", "hybrid", ["text"]) as VectorQuery
    )
      .rerank(await rerankers.RRFReranker.create(1))
      .toArray();
    expect(rrfRows.map((r) => r.id)).toEqual([2, 3, 1]);
    expect(rrfRows[0]._relevance_score).toBeCloseTo(1 / 2 + 1 / 3, 5);

    expect(() => table.search("keyword", "invalid_type")).toThrow(
      /Invalid queryType/,
    );
    expect(() => table.search([1, 0], "hybrid")).toThrow(
      /Hybrid search requires a text query/,
    );
    expect(() =>
      table.search(
        [
          [1, 0],
          [0, 1],
        ],
        "hybrid",
      ),
    ).toThrow(/Hybrid search requires a text query/);
    expect(() =>
      table.search(new MatchQuery("keyword", "text"), "hybrid"),
    ).toThrow(/Hybrid search requires a text query/);
    expect(() =>
      table.search(new MatchQuery("keyword", "text"), "vector"),
    ).toThrow(/Cannot perform vector search on a FullTextQuery/);

    const reusable = table.search("keyword", "hybrid", ["text"]);
    expect((await reusable.toArray()).map((r) => r.id)).toEqual([2, 3, 1]);

    await db.createTable(
      "hybrid_embed",
      [{ id: 10, text: "keyword body", title: "unrelated", vector: [1, 0] }],
      { mode: "overwrite" },
    );
    await table.checkoutLatest();

    await expect(reusable.toArray()).rejects.toThrow(
      /No embedding functions are defined in the table/,
    );
    await expect(
      table.search("keyword", "hybrid", ["text"]).toArray(),
    ).rejects.toThrow(/No embedding functions are defined in the table/);
  });
});

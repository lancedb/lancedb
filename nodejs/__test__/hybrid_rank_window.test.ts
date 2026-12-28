// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";

import type { RecordBatch } from "apache-arrow";
import { type Table, connect } from "../lancedb";
import { Index } from "../lancedb/indices";
import { RRFReranker } from "../lancedb/rerankers";

describe("Hybrid search rank window", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    // Row 0 is the nearest vector but has no text match, row 2 is the best
    // text match but the farthest vector, and row 1 is second in both
    // searches. Row 1 fuses first, but only if both searches return it.
    const rows = [
      { id: 0, text: "zebra", vector: [0, 0] },
      { id: 1, text: "apple banana", vector: [1, 0] },
      { id: 2, text: "apple apple apple", vector: [100, 100] },
    ];
    for (let id = 3; id < 10; id++) {
      rows.push({ id, text: "zebra", vector: [10 + id, 0] });
    }
    table = await db.createTable("t", rows);
    await table.createIndex("text", { config: Index.fts() });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it.each([false, true])(
    "keeps the top result when the limit changes (explicit RRFReranker: %s)",
    async (explicitRrf) => {
      const rrf = explicitRrf ? await RRFReranker.create() : undefined;
      for (const limit of [1, 2, 10]) {
        let query = table
          .query()
          .nearestTo([0, 0])
          .fullTextSearch("apple")
          .limit(limit);
        if (rrf) {
          query = query.rerank(rrf);
        }
        const rows = await query.toArray();
        expect(rows.length).toBe(limit);
        expect(rows[0].id).toBe(1);
      }
    },
  );

  it("explains and analyzes both searches of a hybrid query", async () => {
    const query = table.query().nearestTo([0, 0]).fullTextSearch("apple");
    for (const plan of [await query.explainPlan(), await query.analyzePlan()]) {
      const [vector, fts] = plan.split("FTS Search Plan:");
      expect(vector.startsWith("Vector Search Plan:")).toBe(true);
      expect(vector).toContain("KNNVectorDistance");
      expect(fts).toContain("MatchQuery");
    }
  });

  it("gives a custom reranker limit + offset candidates per side", async () => {
    const rrf = await RRFReranker.create();
    const seen: number[][] = [];
    const custom = {
      rerankHybrid: async (
        query: string,
        vecResults: RecordBatch,
        ftsResults: RecordBatch,
      ) => {
        seen.push([vecResults.numRows, ftsResults.numRows]);
        return rrf.rerankHybrid(query, vecResults, ftsResults);
      },
    };
    const rows = await table
      .query()
      .nearestTo([0, 0])
      .fullTextSearch("apple")
      .rerank(custom)
      .limit(1)
      .toArray();
    expect(rows.length).toBe(1);
    expect(seen).toEqual([[1, 1]]);
  });
});

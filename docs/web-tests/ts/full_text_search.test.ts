// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
import { expect, test } from "@jest/globals";
import * as lancedb from "@lancedb/lancedb";
import { withTempDirectory } from "./util.ts";

test("full text search", async () => {
  await withTempDirectory(async (databaseDir) => {
    const db = await lancedb.connect(databaseDir);

    const words = [
      "apple",
      "banana",
      "cherry",
      "date",
      "elderberry",
      "fig",
      "grape",
    ];

    const data = Array.from({ length: 10_000 }, (_, i) => ({
      vector: Array(1536).fill(i),
      id: i,
      item: `item ${i}`,
      strId: `${i}`,
      doc: words[i % words.length],
    }));

    const tbl = await db.createTable("myVectors", data, { mode: "overwrite" });

    await tbl.createIndex("doc", {
      config: lancedb.Index.fts(),
    });

    // --8<-- [start:full_text_search]
    const result = await tbl
      .query()
      .nearestToText("apple")
      .select(["id", "doc"])
      .limit(10)
      .toArray();
    expect(result.length).toBe(10);
    // --8<-- [end:full_text_search]
  });
}, 10_000);

test("full-text search prefilters with where", async () => {
  await withTempDirectory(async (databaseDir) => {
    const db = await lancedb.connect(databaseDir);

    // --8<-- [start:fts_prefiltering]
    const table = await db.createTable("documents", [
      { text: "Puppy puppy puppy", category: "guide" },
      { text: "Frodo was a happy puppy", category: "pet" },
      { text: "There are several kittens playing", category: "pet" },
    ]);
    await table.createIndex("text", { config: lancedb.Index.fts() });

    const results = await table
      .search("puppy", "fts")
      .where("category = 'pet'")
      .limit(1)
      .toArray();
    // --8<-- [end:fts_prefiltering]

    const unfiltered = await table.search("puppy", "fts").limit(1).toArray();
    expect(unfiltered.map((row) => row.category)).toEqual(["guide"]);
    expect(results.map((row) => row.text)).toEqual(["Frodo was a happy puppy"]);
  });
});

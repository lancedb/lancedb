// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import {
  Index,
  InvalidInputError,
  SnippetGenerator,
  connect,
} from "../lancedb";

describe("Table.snippetGenerator", () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "lancedb-snippet-test-"));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  test("highlights normalized terms, escapes HTML, and budgets Unicode scalars on Embedded tables", async () => {
    const db = await connect(tmpDir);
    const table = await db.createTable("docs", [
      { id: 1, text: "Running in cafés" },
    ]);
    await table.createIndex("text", {
      config: Index.fts({ baseTokenizer: "simple" }),
      name: "text_idx",
    });

    const generator = await table.snippetGenerator("text_idx", "run cafe");
    expect(generator).toBeInstanceOf(SnippetGenerator);

    // Escapes HTML metacharacters and highlights normalized/stemmed terms.
    expect(await generator.snippet(`A & <B> "Running" 'cafés'`)).toBe(
      "A &amp; &lt;B&gt; &quot;<mark>Running</mark>&quot; &#39;<mark>cafés</mark>&#39;",
    );

    // Reusable sequentially and concurrently, even after the table is closed.
    table.close();
    const [first, second, miss] = await Promise.all([
      generator.snippet("Running in cafés"),
      generator.snippet("Only a café here"),
      generator.snippet("nothing matches here"),
    ]);
    expect(first).toBe("<mark>Running</mark> in <mark>cafés</mark>");
    expect(second).toBe("Only a <mark>café</mark> here");
    expect(miss).toBeNull();
  });

  test("favors distinct terms, counts Unicode scalars before escaping, and returns null when no match fits", async () => {
    const db = await connect(tmpDir);
    const table = await db.createTable("docs", [
      { id: 1, text: "Running cafés" },
    ]);
    await table.createIndex("text", {
      config: Index.fts({ baseTokenizer: "simple" }),
      name: "text_idx",
    });

    // "Running cafés 🐕" is 15 Unicode scalar values (16 UTF-16 code units).
    const withEmoji = await table.snippetGenerator("text_idx", "run cafe", {
      maxChars: 15,
    });
    expect(await withEmoji.snippet("Running cafés 🐕")).toBe(
      "<mark>Running</mark> <mark>cafés</mark> 🐕",
    );

    // Escaping must not eat into the source scalar budget.
    const withHtml = await table.snippetGenerator("text_idx", "run", {
      maxChars: 9,
    });
    expect(await withHtml.snippet("<Running>")).toBe(
      "&lt;<mark>Running</mark>&gt;",
    );

    const tooSmall = await table.snippetGenerator("text_idx", "run", {
      maxChars: 2,
    });
    expect(await tooSmall.snippet("running")).toBeNull();

    const zeroBudget = await table.snippetGenerator("text_idx", "run", {
      maxChars: 0,
    });
    expect(await zeroBudget.snippet("running")).toBeNull();

    const emptyQuery = await table.snippetGenerator("text_idx", "   ");
    expect(await emptyQuery.snippet("running")).toBeNull();
  });

  test("supports explicit phrase mode with token position gaps", async () => {
    const db = await connect(tmpDir);
    const table = await db.createTable("docs", [
      { id: 1, text: "Cats on a hat" },
    ]);
    await table.createIndex("text", {
      config: Index.fts({
        baseTokenizer: "simple",
        stem: true,
        removeStopWords: true,
        customStopWords: ["in", "the", "on", "a"],
      }),
      name: "text_idx",
    });

    const phraseGen = await table.snippetGenerator(
      "text_idx",
      "cats in the hats",
      { phrase: true, maxChars: 64 },
    );

    expect(await phraseGen.snippet("Cats on a hat")).toBe(
      "<mark>Cats</mark> on a <mark>hat</mark>",
    );
    expect(await phraseGen.snippet("Cats hat")).toBeNull();
    expect(await phraseGen.snippet("Hats in the cats")).toBeNull();
    expect(await phraseGen.snippet("Cats on a red hat")).toBeNull();

    const tooTightPhrase = await table.snippetGenerator(
      "text_idx",
      "cats in the hats",
      { phrase: true, maxChars: 8 },
    );
    expect(await tooTightPhrase.snippet("Cats on a hat")).toBeNull();
  });

  test("snapshots index configuration when the generator is created", async () => {
    const db = await connect(tmpDir);
    const table = await db.createTable("docs", [
      { id: 1, text: "Rust and LanceDB" },
    ]);
    await table.createIndex("text", {
      config: Index.fts({
        baseTokenizer: "simple",
        stem: false,
        removeStopWords: false,
      }),
      name: "text_idx",
    });

    const before = await table.snippetGenerator("text_idx", "rust");

    await table.createIndex("text", {
      config: Index.fts({
        baseTokenizer: "simple",
        stem: false,
        removeStopWords: true,
        customStopWords: ["rust"],
      }),
      name: "text_idx",
      replace: true,
    });

    const after = await table.snippetGenerator("text_idx", "rust");

    expect(await before.snippet("Rust and LanceDB")).toBe(
      "<mark>Rust</mark> and LanceDB",
    );
    expect(await after.snippet("Rust and LanceDB")).toBeNull();
  });

  test("validates options, missing indexes and input limits", async () => {
    const db = await connect(tmpDir);
    const table = await db.createTable("docs", [{ id: 1, text: "hello" }]);
    await table.createIndex("text", {
      config: Index.fts({ baseTokenizer: "simple", stem: false }),
      name: "text_idx",
    });

    await expect(
      table.snippetGenerator("missing_idx", "hello"),
    ).rejects.toThrow(InvalidInputError);

    await expect(
      table.snippetGenerator("text_idx", "hello", {
        phrase: "yes" as unknown as boolean,
      }),
    ).rejects.toThrow("phrase must be a boolean");

    for (const invalidMaxChars of [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      4294967296,
    ]) {
      await expect(
        table.snippetGenerator("text_idx", "hello", {
          maxChars: invalidMaxChars,
        }),
      ).rejects.toThrow("maxChars must be an integer between 0 and 4294967295");
    }

    const tooManyTerms = Array.from({ length: 129 }, (_, i) => `t${i}`).join(
      " ",
    );
    await expect(
      table.snippetGenerator("text_idx", tooManyTerms),
    ).rejects.toThrow(InvalidInputError);

    const generator = await table.snippetGenerator("text_idx", "hello");
    const oversized = "a".repeat(1024 * 1024 + 1);
    await expect(generator.snippet(oversized)).rejects.toThrow(
      InvalidInputError,
    );
  });
});

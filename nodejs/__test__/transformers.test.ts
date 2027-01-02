// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { execFileSync } from "node:child_process";
import { resolve } from "node:path";

describe("Transformers embedding tokenizer selection", () => {
  // Run init's native ESM import outside Jest's CommonJS sandbox, like a user.
  // The fixture mocks model loading and forbids local/remote model access.
  test.each([
    ["default model", 0],
    ["default tokenizer", 1],
    ["custom tokenizer", 2],
    ["tokenizer registry variable", 3],
    ["tokenizer loading error", 4],
  ])("handles %s", (_name, testCase) => {
    execFileSync(
      process.execPath,
      [
        resolve(__dirname, "fixtures", "transformers_tokenizer.cjs"),
        String(testCase),
      ],
      { stdio: "pipe", timeout: 15_000 },
    );
  });
});

test("Transformers embeddings ignore padding from longer texts in a batch", () => {
  execFileSync(
    process.execPath,
    [resolve(__dirname, "fixtures", "transformers_pooling.cjs")],
    { stdio: "pipe", timeout: 15_000 },
  );
});

test("Transformers embeddings apply maxLength and addSpecialTokens", () => {
  execFileSync(
    process.execPath,
    [
      resolve(__dirname, "fixtures", "transformers_pooling.cjs"),
      "tokenizer-options",
    ],
    { stdio: "pipe", timeout: 15_000 },
  );
});

describe("Transformers embedding dimension validation", () => {
  test.each([
    ["accepts matching declared dimensions", "matching-ndims"],
    ["rejects declared dimensions smaller than pooled width", "smaller-ndims"],
    ["rejects declared dimensions larger than pooled width", "larger-ndims"],
    [
      "rejects pooled width differing from model hidden_size",
      "model-width-mismatch",
    ],
    [
      "rejects non-positive or non-integer declared dimensions",
      "invalid-ndims",
    ],
  ])("%s", (_name, testCase) => {
    execFileSync(
      process.execPath,
      [resolve(__dirname, "fixtures", "transformers_pooling.cjs"), testCase],
      { stdio: "pipe", timeout: 15_000 },
    );
  });
});

test("TransformersEmbeddingFunction.computeSourceEmbeddings([]) resolves to [] without calling tokenizer", () => {
  execFileSync(
    process.execPath,
    [resolve(__dirname, "fixtures", "transformers_pooling.cjs"), "empty-input"],
    { stdio: "pipe", timeout: 15_000 },
  );
});

describe("Transformers embedding float32 coordinate validation", () => {
  test.each([
    [
      "rejects non-finite, out-of-range, and non-numeric pooled coordinates",
      "invalid-float32-values",
    ],
    [
      "accepts float32 boundary values and subnormals",
      "valid-float32-boundaries",
    ],
    [
      "rejects invalid pooled coordinates during table writes leaving table empty",
      "invalid-float32-table-write",
    ],
  ])("%s", (_name, testCase) => {
    execFileSync(
      process.execPath,
      [resolve(__dirname, "fixtures", "transformers_pooling.cjs"), testCase],
      { stdio: "pipe", timeout: 15_000 },
    );
  });
});

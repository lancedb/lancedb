// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  TransformersEmbeddingFunction,
  resolveTextPairs,
  tokenizerCallOptions,
} from "../lancedb/embedding/transformers";

describe("TransformersEmbeddingFunction validation", () => {
  test("ndims() throws before init() when ndims is not configured", () => {
    const fn = new TransformersEmbeddingFunction();
    expect(() => fn.ndims()).toThrow(
      "something went wrong: embedding function not initialized. Please call init()",
    );
  });

  test("ndims() returns explicit ndims before init()", () => {
    const fn = new TransformersEmbeddingFunction({ ndims: 4 });
    expect(fn.ndims()).toBe(4);
  });

  test.each([null, undefined, 123])(
    "computeQueryEmbeddings(%p) rejects non-string input without calling computeSourceEmbeddings",
    async (input) => {
      const fn = new TransformersEmbeddingFunction();
      const sourceSpy = jest.spyOn(fn, "computeSourceEmbeddings");
      await expect(
        fn.computeQueryEmbeddings(input as unknown as string),
      ).rejects.toThrow("Data must be a string");
      expect(sourceSpy).not.toHaveBeenCalled();
    },
  );

  describe("tokenizerOptions.textPair", () => {
    test("a string pair is broadcast to every row", () => {
      expect(resolveTextPairs("long", 3)).toEqual(["long", "long", "long"]);
      expect(resolveTextPairs("long", 0)).toEqual([]);
    });

    test("an array pair aligns one-to-one with the input rows", () => {
      expect(resolveTextPairs(["a", "b"], 2)).toEqual(["a", "b"]);
    });

    test("a length mismatch is an error, not a silent mispairing", () => {
      expect(() => resolveTextPairs(["only"], 2)).toThrow(
        /one entry per input row: expected 2 entries, got 1/,
      );
      expect(() => resolveTextPairs(["a", "b", "c"], 2)).toThrow(
        /expected 2 entries, got 3/,
      );
    });

    test("non-string pair entries are rejected", () => {
      expect(() =>
        resolveTextPairs(["a", 42] as unknown as string[], 2),
      ).toThrow(/textPair\[1\] must be a string/);
    });

    test("pairs reach the tokenizer as text_pair, not textPair", () => {
      const options = tokenizerCallOptions(
        { padding: true, textPair: ["long"] },
        ["long"],
      );
      // biome-ignore lint/style/useNamingConvention: Transformers.js option name.
      expect(options).toEqual({ padding: true, text_pair: ["long"] });
      expect(options).not.toHaveProperty("textPair");
    });

    test("without pairs no text_pair is sent", () => {
      expect(tokenizerCallOptions({ padding: true })).toEqual({
        padding: true,
      });
    });
  });
});

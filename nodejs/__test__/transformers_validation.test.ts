// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { TransformersEmbeddingFunction } from "../lancedb/embedding/transformers";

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
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { getRegistry } from "../lancedb/embedding/registry";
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

  test.each([
    ["name", "BAAI/bge-small-en-v1.5"],
    ["device", "cuda"],
    ["revision", "main"],
  ])(
    "rejects Python metadata containing %s before loading a model",
    async (key, value) => {
      const init = jest
        .spyOn(TransformersEmbeddingFunction.prototype, "init")
        .mockResolvedValue();
      const metadata = new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "huggingface",
              // biome-ignore lint/style/useNamingConvention: Python table metadata
              source_column: "text",
              // biome-ignore lint/style/useNamingConvention: Python table metadata
              vector_column: "vector",
              model: { [key]: value },
            },
          ]),
        ],
      ]);

      try {
        await expect(getRegistry().parseFunctions(metadata)).rejects.toThrow(
          `Unsupported Transformers options: ${key}.`,
        );
        expect(init).not.toHaveBeenCalled();
      } finally {
        init.mockRestore();
      }
    },
  );
});

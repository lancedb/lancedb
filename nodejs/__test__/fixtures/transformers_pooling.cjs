// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

const assert = require("node:assert/strict");
const {
  TransformersEmbeddingFunction,
} = require("../../dist/embedding/transformers");

async function main() {
  const transformers = await import("@huggingface/transformers");
  transformers.env.allowRemoteModels = false;
  transformers.env.allowLocalModels = false;

  const tokenIds = { short: [1], long: [2, 3] };
  const tokenVectors = [
    [100, 200],
    [1, 5],
    [2, 6],
    [6, 10],
  ];

  transformers.AutoTokenizer.from_pretrained = async () => (texts, options) => {
    assert.equal(options.padding, true);
    const rows = texts.map((text) => tokenIds[text]);
    const width = Math.max(...rows.map((row) => row.length));
    const ids = rows.flatMap((row) => [
      ...row,
      ...Array(width - row.length).fill(0),
    ]);
    const dims = [rows.length, width];
    return {
      // biome-ignore lint/style/useNamingConvention: Transformers tokenizer output.
      input_ids: new transformers.Tensor(
        "int64",
        BigInt64Array.from(ids, BigInt),
        dims,
      ),
      // biome-ignore lint/style/useNamingConvention: Transformers tokenizer output.
      attention_mask: new transformers.Tensor(
        "int64",
        BigInt64Array.from(ids, (id) => (id === 0 ? 0n : 1n)),
        dims,
      ),
    };
  };
  transformers.AutoModel.from_pretrained = async () => ({
    config: {
      // biome-ignore lint/style/useNamingConvention: Transformers model config.
      hidden_size: 2,
    },
    async forward({ input_ids: inputIds }) {
      const values = Array.from(
        inputIds.data,
        (id) => tokenVectors[Number(id)],
      ).flat();
      return {
        // biome-ignore lint/style/useNamingConvention: Transformers model output.
        last_hidden_state: new transformers.Tensor(
          "float32",
          Float32Array.from(values),
          [...inputIds.dims, 2],
        ),
      };
    },
  });

  const embedding = new TransformersEmbeddingFunction();
  await embedding.init();
  const individual = await embedding.computeQueryEmbeddings("short");
  assert.deepEqual(individual, [1, 5]);
  assert.deepEqual(await embedding.computeSourceEmbeddings(["short", "long"]), [
    individual,
    [4, 8],
  ]);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});

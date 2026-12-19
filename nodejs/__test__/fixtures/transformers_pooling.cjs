// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

const assert = require("node:assert/strict");
const { mkdtempSync, rmSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { Utf8 } = require("apache-arrow");
const { connect } = require("../../dist");
const { LanceSchema } = require("../../dist/embedding");
const {
  TransformersEmbeddingFunction,
} = require("../../dist/embedding/transformers");

async function createMockTransformers(
  hiddenSize = 2,
  outputWidth = hiddenSize ?? 2,
) {
  const transformers = await import("@huggingface/transformers");
  transformers.env.allowRemoteModels = false;
  transformers.env.allowLocalModels = false;

  const baseVectors = [
    [100, 200],
    [1, 5],
    [2, 6],
    [6, 10],
  ];
  const tokenVectors = baseVectors.map((vec) =>
    Array.from({ length: outputWidth }, (_, index) => vec[index % vec.length]),
  );

  const tokenizer = new transformers.PreTrainedTokenizer(
    {
      version: "1.0",
      truncation: null,
      padding: null,
      normalizer: null,
      decoder: null,
      // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
      added_tokens: [],
      // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
      pre_tokenizer: { type: "Whitespace" },
      // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
      post_processor: null,
      model: {
        type: "WordLevel",
        vocab: { "[PAD]": 0, short: 1, long: 2, longer: 3, "[UNK]": 4 },
        // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
        unk_token: "[UNK]",
      },
    },
    {
      // biome-ignore lint/style/useNamingConvention: tokenizer configuration schema.
      tokenizer_class: "PreTrainedTokenizer",
      // biome-ignore lint/style/useNamingConvention: tokenizer configuration schema.
      unk_token: "[UNK]",
      // biome-ignore lint/style/useNamingConvention: tokenizer configuration schema.
      pad_token: "[PAD]",
      // biome-ignore lint/style/useNamingConvention: tokenizer configuration schema.
      model_max_length: 2,
    },
  );
  let forwardCalls = 0;
  let tokenizerCalls = 0;
  transformers.AutoTokenizer.from_pretrained = async () => (texts, options) => {
    tokenizerCalls++;
    return tokenizer(texts, options);
  };
  transformers.AutoModel.from_pretrained = async () => ({
    config:
      hiddenSize == null
        ? {}
        : {
            // biome-ignore lint/style/useNamingConvention: Transformers model config.
            hidden_size: hiddenSize,
          },
    async forward({ input_ids: inputIds }) {
      forwardCalls += 1;
      const values = Array.from(
        inputIds.data,
        (id) => tokenVectors[Number(id)],
      ).flat();
      return {
        // biome-ignore lint/style/useNamingConvention: Transformers model output.
        last_hidden_state: new transformers.Tensor(
          "float32",
          Float32Array.from(values),
          [...inputIds.dims, outputWidth],
        ),
      };
    },
  });

  return {
    transformers,
    tokenizer,
    getForwardCalls: () => forwardCalls,
    getTokenizerCalls: () => tokenizerCalls,
  };
}

async function runPoolingChecks() {
  const { tokenizer, getTokenizerCalls } = await createMockTransformers();

  const embedding = new TransformersEmbeddingFunction();
  await embedding.init();
  const individual = await embedding.computeQueryEmbeddings("short");
  assert.deepEqual(individual, [1, 5]);
  assert.deepEqual(
    await embedding.computeSourceEmbeddings(["short", "long longer"]),
    [individual, [4, 8]],
  );
  // Tokens past the tokenizer's maximum length must not reach the model.
  assert.deepEqual(
    await embedding.computeSourceEmbeddings(["short", "long longer short"]),
    [individual, [4, 8]],
  );

  assert.deepEqual(
    await embedding.computeSourceEmbeddings([null, "short", null]),
    [null, individual, null],
  );

  const texts = ["", "long longer"];
  const attentionMask = tokenizer(texts, { padding: true }).attention_mask;
  assert.deepEqual(attentionMask.tolist(), [
    [0n, 0n],
    [1n, 1n],
  ]);

  const directory = mkdtempSync(join(tmpdir(), "lancedb-embedding-pooling-"));
  const db = await connect(directory);
  try {
    const schema = LanceSchema({
      text: embedding.sourceField(new Utf8()),
      vector: embedding.vectorField(),
    });
    const table = await db.createEmptyTable("embeddings", schema);
    const error = /input at index 0 has no valid tokens/;
    await assert.rejects(embedding.computeSourceEmbeddings(texts), error);
    const callsBeforeAdd = getTokenizerCalls();
    await assert.rejects(table.add(texts.map((text) => ({ text }))), error);
    assert.equal(getTokenizerCalls() - callsBeforeAdd, 1);
    assert.equal(await table.countRows(), 0);
    await table.add([{ text: "long longer" }]);
    const [row] = await table.query().toArray();
    assert.deepEqual([...row.vector], [4, 8]);

    for (const mode of ["auto", "vector"]) {
      const callsBeforeSearch = getTokenizerCalls();
      await assert.rejects(table.search("", mode).limit(1).toArray(), error);
      assert.equal(getTokenizerCalls() - callsBeforeSearch, 1);
    }

    await table.add([{ text: null }, { text: "short" }]);
    const nullRows = await table.query().where("text IS NULL").toArray();
    assert.deepEqual(
      nullRows.map((nullRow) => nullRow.vector),
      [null],
    );
    assert.equal(await table.countRows("vector IS NOT NULL"), 2);
  } finally {
    db.close();
    rmSync(directory, { recursive: true, force: true });
  }
}

async function main() {
  const testCase = process.argv[2] ?? "pooling";

  switch (testCase) {
    case "pooling":
      await runPoolingChecks();
      return;
    case "matching-ndims": {
      await createMockTransformers(2, 2);
      const embedding = new TransformersEmbeddingFunction({ ndims: 2 });
      await embedding.init();
      assert.deepEqual(await embedding.computeQueryEmbeddings("short"), [1, 5]);
      assert.deepEqual(
        await embedding.computeSourceEmbeddings(["short", "long longer"]),
        [
          [1, 5],
          [4, 8],
        ],
      );
      return;
    }
    case "smaller-ndims": {
      await createMockTransformers(2, 2);
      const embedding = new TransformersEmbeddingFunction({ ndims: 1 });
      await embedding.init();
      const error = /dimension mismatch.*expected 1.*got 2/i;
      await assert.rejects(
        embedding.computeSourceEmbeddings(["short", "long longer"]),
        error,
      );
      await assert.rejects(embedding.computeQueryEmbeddings("short"), error);
      return;
    }
    case "larger-ndims": {
      await createMockTransformers(2, 2);
      const embedding = new TransformersEmbeddingFunction({ ndims: 3 });
      await embedding.init();
      const error = /dimension mismatch.*expected 3.*got 2/i;
      await assert.rejects(
        embedding.computeSourceEmbeddings(["short", "long longer"]),
        error,
      );
      await assert.rejects(embedding.computeQueryEmbeddings("short"), error);
      return;
    }
    case "model-width-mismatch": {
      await createMockTransformers(2, 3);
      const embedding = new TransformersEmbeddingFunction();
      await embedding.init();
      const error = /dimension mismatch.*expected 2.*got 3/i;
      await assert.rejects(
        embedding.computeSourceEmbeddings(["short", "long longer"]),
        error,
      );
      await assert.rejects(embedding.computeQueryEmbeddings("short"), error);
      return;
    }
    case "invalid-ndims": {
      const { getForwardCalls } = await createMockTransformers(2, 2);
      const positiveIntError = /dimensions must be a positive integer/i;
      for (const badNdims of [
        0,
        -1,
        1.5,
        Number.NaN,
        Number.POSITIVE_INFINITY,
      ]) {
        const embedding = new TransformersEmbeddingFunction({
          ndims: badNdims,
        });
        await embedding.init();
        assert.throws(() => embedding.ndims(), positiveIntError);
        assert.throws(() => embedding.vectorField(), positiveIntError);
        await assert.rejects(
          embedding.computeSourceEmbeddings(["short"]),
          positiveIntError,
        );
        await assert.rejects(
          embedding.computeQueryEmbeddings("short"),
          positiveIntError,
        );
      }
      assert.equal(getForwardCalls(), 0);

      const { getForwardCalls: getZeroForwardCalls } =
        await createMockTransformers(0, 2);
      const zeroHiddenEmbedding = new TransformersEmbeddingFunction();
      await zeroHiddenEmbedding.init();
      assert.throws(() => zeroHiddenEmbedding.ndims(), positiveIntError);
      assert.throws(() => zeroHiddenEmbedding.vectorField(), positiveIntError);
      await assert.rejects(
        zeroHiddenEmbedding.computeSourceEmbeddings(["short"]),
        positiveIntError,
      );
      await assert.rejects(
        zeroHiddenEmbedding.computeQueryEmbeddings("short"),
        positiveIntError,
      );
      assert.equal(getZeroForwardCalls(), 0);

      const { getForwardCalls: getMissingForwardCalls } =
        await createMockTransformers(null, 2);
      const missingHiddenEmbedding = new TransformersEmbeddingFunction();
      await missingHiddenEmbedding.init();
      const missingHiddenError = /hidden_size not found in model config/;
      assert.throws(() => missingHiddenEmbedding.ndims(), missingHiddenError);
      assert.throws(
        () => missingHiddenEmbedding.vectorField(),
        missingHiddenError,
      );
      await assert.rejects(
        missingHiddenEmbedding.computeSourceEmbeddings(["short"]),
        missingHiddenError,
      );
      await assert.rejects(
        missingHiddenEmbedding.computeQueryEmbeddings("short"),
        missingHiddenError,
      );
      assert.equal(getMissingForwardCalls(), 0);
      return;
    }
    case "empty-input": {
      const transformers = await import("@huggingface/transformers");
      transformers.env.allowRemoteModels = false;
      transformers.env.allowLocalModels = false;

      let tokenizerCalls = 0;
      let forwardCalls = 0;
      transformers.AutoTokenizer.from_pretrained = async () => {
        return async (texts) => {
          tokenizerCalls += 1;
          if (texts.length === 0) {
            throw new Error("tokenizer must not be called with []");
          }
          throw new Error(
            `unexpected tokenizer texts: ${JSON.stringify(texts)}`,
          );
        };
      };
      transformers.AutoModel.from_pretrained = async () => ({
        config: {
          // biome-ignore lint/style/useNamingConvention: Transformers model config.
          hidden_size: 2,
        },
        async forward() {
          forwardCalls += 1;
          throw new Error("model.forward must not be called for []");
        },
      });

      const embedding = new TransformersEmbeddingFunction();
      await embedding.init();
      assert.deepEqual(await embedding.computeSourceEmbeddings([]), []);
      assert.equal(tokenizerCalls, 0);
      assert.equal(forwardCalls, 0);
      return;
    }
    default:
      throw new Error(`Unknown test case: ${testCase}`);
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});

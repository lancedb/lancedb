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

const FLOAT32_MAX = (2 - 2 ** -23) * 2 ** 127;

async function createMockTransformers(
  hiddenSize = 2,
  outputWidth = hiddenSize ?? 2,
  postProcessor = null,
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
      post_processor: postProcessor,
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
  transformers.AutoTokenizer.from_pretrained = async () => tokenizer;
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

  return { transformers, tokenizer, getForwardCalls: () => forwardCalls };
}

async function runPoolingChecks() {
  const { tokenizer } = await createMockTransformers();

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
    await assert.rejects(table.add(texts.map((text) => ({ text }))), error);
    assert.equal(await table.countRows(), 0);
    await table.add([{ text: "long longer" }]);
    const [row] = await table.query().toArray();
    assert.deepEqual([...row.vector], [4, 8]);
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
    case "tokenizer-options": {
      // Start every text with the special token "short".
      await createMockTransformers(2, 2, {
        type: "TemplateProcessing",
        single: [
          // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
          { SpecialToken: { id: "short", type_id: 0 } },
          // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
          { Sequence: { id: "A", type_id: 0 } },
        ],
        pair: [],
        // biome-ignore lint/style/useNamingConvention: tokenizer JSON schema.
        special_tokens: { short: { id: "short", ids: [1], tokens: ["short"] } },
      });
      for (const [tokenizerOptions, expected] of [
        [undefined, [1.5, 5.5]],
        [{ maxLength: undefined, addSpecialTokens: undefined }, [1.5, 5.5]],
        [{ maxLength: 1 }, [1, 5]],
        [{ addSpecialTokens: false }, [4, 8]],
        [{ maxLength: 1, addSpecialTokens: false }, [2, 6]],
      ]) {
        const embedding = new TransformersEmbeddingFunction({
          tokenizerOptions,
        });
        await embedding.init();
        assert.deepEqual(
          await embedding.computeQueryEmbeddings("long longer"),
          expected,
        );
      }

      const untruncated = new TransformersEmbeddingFunction({
        tokenizerOptions: {
          maxLength: 1,
          addSpecialTokens: false,
          truncation: false,
        },
      });
      await untruncated.init();
      assert.deepEqual(
        await untruncated.computeSourceEmbeddings(["long longer", "short"]),
        [
          [4, 8],
          [1, 5],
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
    case "invalid-float32-values": {
      const { transformers } = await createMockTransformers(2, 2);
      const invalidCases = [
        {
          name: "Float32 NaN",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float32",
              Float32Array.from(
                Array.from({ length: dims[0] * dims[1] }, (_, i) =>
                  i === 0 ? [Number.NaN, 1] : [1, 2],
                ).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "Float32 +Infinity",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float32",
              Float32Array.from(
                Array.from({ length: dims[0] * dims[1] }, (_, i) =>
                  i === 0 ? [Number.POSITIVE_INFINITY, 1] : [1, 2],
                ).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "Float32 -Infinity",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float32",
              Float32Array.from(
                Array.from({ length: dims[0] * dims[1] }, (_, i) =>
                  i === 0 ? [Number.NEGATIVE_INFINITY, 1] : [1, 2],
                ).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "Float64 positive overflow (1e40)",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float64",
              Float64Array.from(
                Array.from({ length: dims[0] * dims[1] }, () => [
                  1e40, 1,
                ]).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "Float64 negative overflow (-1e40)",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float64",
              Float64Array.from(
                Array.from({ length: dims[0] * dims[1] }, () => [
                  -1e40, 1,
                ]).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "Float64 just above FLOAT32_MAX (3.4028235e38)",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float64",
              Float64Array.from(
                Array.from({ length: dims[0] * dims[1] }, () => [
                  3.4028235e38, 1,
                ]).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "Float64 rounding overflow (3.4028236e38)",
          makeTensor: (dims) =>
            new transformers.Tensor(
              "float64",
              Float64Array.from(
                Array.from({ length: dims[0] * dims[1] }, () => [
                  3.4028236e38, 1,
                ]).flat(),
              ),
              [...dims, 2],
            ),
        },
        {
          name: "BigInt64Array pooled data",
          makeTensor: (dims) => {
            const data = Array.from({ length: dims[0] * dims[1] * 2 }, () => 1);
            data.constructor = function bigIntArrayFactory(len) {
              const target = new BigInt64Array(len);
              return new Proxy(target, {
                get(t, prop) {
                  const val = Reflect.get(t, prop, t);
                  return typeof val === "function" ? val.bind(t) : val;
                },
                set(t, prop, val) {
                  if (typeof prop === "string" && /^\d+$/.test(prop)) {
                    t[Number(prop)] = BigInt(Math.trunc(val));
                    return true;
                  }
                  return Reflect.set(t, prop, val, t);
                },
              });
            };
            return { type: "int64", data, dims: [...dims, 2] };
          },
        },
      ];

      for (const { makeTensor } of invalidCases) {
        transformers.AutoModel.from_pretrained = async () => ({
          config: {
            // biome-ignore lint/style/useNamingConvention: Transformers model config.
            hidden_size: 2,
          },
          async forward({ input_ids: inputIds }) {
            return {
              // biome-ignore lint/style/useNamingConvention: Transformers model output.
              last_hidden_state: makeTensor(inputIds.dims),
            };
          },
        });
        const embedding = new TransformersEmbeddingFunction();
        await embedding.init();
        const error = /Transformers returned an invalid embedding at index 0/i;
        await assert.rejects(
          embedding.computeSourceEmbeddings(["short"]),
          error,
        );
        await assert.rejects(embedding.computeQueryEmbeddings("short"), error);
      }

      // Second item invalid reports index 1
      transformers.AutoModel.from_pretrained = async () => ({
        config: {
          // biome-ignore lint/style/useNamingConvention: Transformers model config.
          hidden_size: 2,
        },
        async forward({ input_ids: inputIds }) {
          const [batch, seq] = inputIds.dims;
          const values = [];
          for (let b = 0; b < batch; b++) {
            for (let s = 0; s < seq; s++) {
              values.push(b === 1 ? Number.NaN : 1, 2);
            }
          }
          return {
            // biome-ignore lint/style/useNamingConvention: Transformers model output.
            last_hidden_state: new transformers.Tensor(
              "float32",
              Float32Array.from(values),
              [batch, seq, 2],
            ),
          };
        },
      });
      const batchEmbedding = new TransformersEmbeddingFunction();
      await batchEmbedding.init();
      await assert.rejects(
        batchEmbedding.computeSourceEmbeddings(["short", "long"]),
        /Transformers returned an invalid embedding at index 1/i,
      );
      return;
    }
    case "valid-float32-boundaries": {
      const { transformers } = await createMockTransformers(2, 2);
      transformers.AutoModel.from_pretrained = async () => ({
        config: {
          // biome-ignore lint/style/useNamingConvention: Transformers model config.
          hidden_size: 2,
        },
        async forward({ input_ids: inputIds }) {
          return {
            // biome-ignore lint/style/useNamingConvention: Transformers model output.
            last_hidden_state: new transformers.Tensor(
              "float32",
              Float32Array.from([FLOAT32_MAX, -FLOAT32_MAX]),
              [...inputIds.dims, 2],
            ),
          };
        },
      });
      const embedding = new TransformersEmbeddingFunction();
      await embedding.init();
      assert.deepEqual(await embedding.computeQueryEmbeddings("short"), [
        FLOAT32_MAX,
        -FLOAT32_MAX,
      ]);
      assert.deepEqual(await embedding.computeSourceEmbeddings(["short"]), [
        [FLOAT32_MAX, -FLOAT32_MAX],
      ]);

      // Zero, -0, and subnormals in Float64Array stay valid float32 coordinates
      transformers.AutoModel.from_pretrained = async () => ({
        config: {
          // biome-ignore lint/style/useNamingConvention: Transformers model config.
          hidden_size: 2,
        },
        async forward({ input_ids: inputIds }) {
          return {
            // biome-ignore lint/style/useNamingConvention: Transformers model output.
            last_hidden_state: new transformers.Tensor(
              "float64",
              Float64Array.from([-0, 1.401298464324817e-45]),
              [...inputIds.dims, 2],
            ),
          };
        },
      });
      const subnormalEmbedding = new TransformersEmbeddingFunction();
      await subnormalEmbedding.init();
      assert.deepEqual(
        await subnormalEmbedding.computeQueryEmbeddings("short"),
        [0, 1.401298464324817e-45],
      );
      return;
    }
    case "invalid-float32-table-write": {
      const { transformers } = await createMockTransformers(2, 2);
      transformers.AutoModel.from_pretrained = async () => ({
        config: {
          // biome-ignore lint/style/useNamingConvention: Transformers model config.
          hidden_size: 2,
        },
        async forward({ input_ids: inputIds }) {
          return {
            // biome-ignore lint/style/useNamingConvention: Transformers model output.
            last_hidden_state: new transformers.Tensor(
              "float64",
              Float64Array.from([1e40, 0.5]),
              [...inputIds.dims, 2],
            ),
          };
        },
      });
      const embedding = new TransformersEmbeddingFunction();
      await embedding.init();

      const directory = mkdtempSync(join(tmpdir(), "lancedb-tf-float32-"));
      const db = await connect(directory);
      try {
        const schema = LanceSchema({
          text: embedding.sourceField(new Utf8()),
          vector: embedding.vectorField(),
        });
        const table = await db.createEmptyTable("embeddings", schema);
        await assert.rejects(
          table.add([{ text: "short" }]),
          /Transformers returned an invalid embedding at index 0/i,
        );
        assert.equal(await table.countRows(), 0);
      } finally {
        db.close();
        rmSync(directory, { recursive: true, force: true });
      }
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

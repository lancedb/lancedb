// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Float, Float32 } from "../arrow";
import {
  EmbeddingFunction,
  type FunctionOptions,
  embedNonNullTexts,
  isFloat32Coordinate,
} from "./embedding_function";
import { registerBuiltIn } from "./registry";

const DEFAULT_MODEL = "Xenova/all-MiniLM-L6-v2";

export type XenovaTransformerOptions = {
  /** The wasm compatible model to use */
  model: string;
  /**
   * The wasm compatible tokenizer to use
   * If not provided, it will use the default tokenizer for the model
   */
  tokenizer?: string;
  /**
   * The number of dimensions of the embeddings
   *
   * We will attempt to infer this from the model config if not provided.
   * Since there isn't a standard way to get this information from the model,
   * you may need to manually specify this if using a model that doesn't have a 'hidden_size' in the config.
   * */
  ndims?: number;
  /**
   * Options for the tokenizer
   *
   * Texts longer than the tokenizer's maximum length are truncated unless
   * `truncation` is set to `false`.
   *
   * `maxLength` and `addSpecialTokens` change the vectors. Queries have to use
   * the same values as the stored data, including queries whose vectors come
   * from another client. Embed the stored data again after changing them.
   */
  tokenizerOptions?: {
    textPair?: string | string[];
    padding?: boolean | "max_length";
    addSpecialTokens?: boolean;
    truncation?: boolean;
    maxLength?: number;
  };
};

export class TransformersEmbeddingFunction extends EmbeddingFunction<
  string,
  Partial<XenovaTransformerOptions>
> {
  #model?: import("@huggingface/transformers").PreTrainedModel;
  #tokenizer?: import("@huggingface/transformers").PreTrainedTokenizer;
  #meanPooling?: typeof import("@huggingface/transformers").mean_pooling;
  #modelName: XenovaTransformerOptions["model"];
  #tokenizerName: string;
  #initialized = false;
  #tokenizerOptions: XenovaTransformerOptions["tokenizerOptions"];
  #ndims?: number;

  /**
   * The model and tokenizer repositories these options download, other than
   * the default model. See `EmbeddingFunctionConstructor.loadedModels`.
   */
  static loadedModels(options: FunctionOptions): [string, undefined][] {
    const model = options.model ?? DEFAULT_MODEL;
    const names = new Set([model, options.tokenizer ?? model]);
    names.delete(DEFAULT_MODEL);
    return [...names].map((name) => [String(name), undefined]);
  }

  constructor(
    optionsRaw: Partial<XenovaTransformerOptions> = {
      model: DEFAULT_MODEL,
    },
  ) {
    super();
    const options = this.resolveVariables(optionsRaw);

    const modelName = options?.model ?? DEFAULT_MODEL;
    this.#tokenizerOptions = {
      padding: true,
      truncation: true,
      ...options.tokenizerOptions,
    };

    this.#ndims = options.ndims;
    this.#modelName = modelName;
    this.#tokenizerName = options.tokenizer ?? modelName;
  }

  async init() {
    let transformers: typeof import("@huggingface/transformers");
    try {
      // SAFETY:
      // since typescript transpiles `import` to `require`, we need to do this in an unsafe way
      // We can't use `require` because `@huggingface/transformers` is an ESM module
      // and we can't use `import` directly because typescript will transpile it to `require`.
      // and we want to remain compatible with both ESM and CJS modules
      // so we use `eval` to bypass typescript for this specific import.
      transformers = await eval('import("@huggingface/transformers")');
    } catch (e) {
      throw new Error(`error loading @huggingface/transformers\nReason: ${e}`);
    }

    try {
      this.#model = await transformers.AutoModel.from_pretrained(
        this.#modelName,
        { dtype: "fp32" },
      );
    } catch (e) {
      throw new Error(
        `error loading model ${this.#modelName}. Make sure you are using a wasm compatible model.\nReason: ${e}`,
      );
    }
    try {
      this.#tokenizer = await transformers.AutoTokenizer.from_pretrained(
        this.#tokenizerName,
      );
    } catch (e) {
      throw new Error(
        `error loading tokenizer ${this.#tokenizerName}. Make sure you are using a wasm compatible model:\nReason: ${e}`,
      );
    }
    this.#meanPooling = transformers.mean_pooling;
    this.#initialized = true;
  }

  ndims(): number {
    if (this.#ndims !== undefined) {
      if (!Number.isInteger(this.#ndims) || this.#ndims <= 0) {
        throw new Error(
          `Transformers embedding dimensions must be a positive integer, got ${this.#ndims}`,
        );
      }
      return this.#ndims;
    } else {
      if (!this.#initialized || !this.#model) {
        throw new Error(
          "something went wrong: embedding function not initialized. Please call init()",
        );
      }
      const config = this.#model.config;

      // biome-ignore lint/style/useNamingConvention: we don't control this name.
      const ndims = (config as unknown as { hidden_size: number }).hidden_size;
      if (ndims === undefined || ndims === null) {
        throw new Error(
          "hidden_size not found in model config, you may need to manually specify the embedding dimensions. ",
        );
      }
      if (!Number.isInteger(ndims) || ndims <= 0) {
        throw new Error(
          `Transformers embedding dimensions must be a positive integer, got ${ndims}`,
        );
      }
      return ndims;
    }
  }

  embeddingDataType(): Float {
    return new Float32();
  }

  async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
    // this should only happen if the user is trying to use the function directly.
    // Anything going through the registry should already be initialized.
    if (!this.#initialized) {
      return Promise.reject(
        new Error(
          "something went wrong: embedding function not initialized. Please call init()",
        ),
      );
    }
    return embedNonNullTexts(data, (texts) => this.#embed(texts));
  }

  async #embed(data: string[]): Promise<number[][]> {
    const stride = this.ndims();
    const tokenizer = this.#tokenizer!;
    const model = this.#model!;

    const { maxLength, addSpecialTokens, ...options } =
      this.#tokenizerOptions ?? {};
    const inputs = await tokenizer(data, {
      // Without truncation, Transformers.js can't pad a batch that has a text
      // longer than `max_length`.
      // biome-ignore lint/style/useNamingConvention: Transformers.js option name
      max_length:
        options.truncation === false && options.padding === true
          ? undefined
          : maxLength,
      // biome-ignore lint/style/useNamingConvention: Transformers.js option name
      add_special_tokens: addSpecialTokens,
      ...options,
    });
    const attentionMask = inputs.attention_mask;
    const [batchSize, tokenCount] = attentionMask.dims;
    const mask = attentionMask.data;
    for (let index = 0; index < batchSize; index++) {
      const offset = index * tokenCount;
      let hasToken = false;
      for (let i = offset; i < offset + tokenCount; i++) {
        if (mask[i]) {
          hasToken = true;
          break;
        }
      }
      if (!hasToken) {
        throw new Error(
          `Transformers embedding input at index ${index} has no valid tokens`,
        );
      }
    }

    const outputs = await model.forward(inputs);
    const tokens = outputs[Object.keys(outputs)[0]];
    const pooled = this.#meanPooling!(tokens, attentionMask);

    // TODO: support other data types
    const tokenData = pooled.data;

    const pooledDims = pooled.dims;
    let nItems = batchSize;
    if (pooledDims !== undefined) {
      if (!Array.isArray(pooledDims) || pooledDims.length !== 2) {
        throw new Error(
          `Transformers pooled tensor shape mismatch: expected [${batchSize}, ${stride}], got ${JSON.stringify(pooledDims)}`,
        );
      }
      const [pooledBatch, actualWidth] = pooledDims;
      if (pooledBatch !== batchSize) {
        throw new Error(
          `Transformers embedding batch size mismatch: expected ${batchSize}, got ${pooledBatch}`,
        );
      }
      if (actualWidth !== stride) {
        throw new Error(
          `Transformers embedding dimension mismatch: expected ${stride}, got ${actualWidth}`,
        );
      }
      nItems = pooledBatch;
    }

    const expectedLength = nItems * stride;
    if (tokenData.length !== expectedLength) {
      throw new Error(
        `Transformers embedding data length mismatch: expected ${expectedLength} (${nItems} x ${stride}), got ${tokenData.length}`,
      );
    }

    const embeddings = new Array<number[]>(nItems);
    for (let i = 0; i < nItems; i++) {
      const start = i * stride;
      const vector = new Array<number>(stride);
      for (let j = 0; j < stride; j++) {
        const value = tokenData[start + j];
        if (!isFloat32Coordinate(value)) {
          throw new Error(
            `Transformers returned an invalid embedding at index ${i}: expected finite float32 numbers`,
          );
        }
        vector[j] = value;
      }
      embeddings[i] = vector;
    }
    return embeddings;
  }

  async computeQueryEmbeddings(data: string): Promise<number[]> {
    if (typeof data !== "string") {
      throw new Error("Data must be a string");
    }
    return (await this.computeSourceEmbeddings([data]))[0];
  }
}

registerBuiltIn("huggingface", TransformersEmbeddingFunction);

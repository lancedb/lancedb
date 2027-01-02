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
   */
  tokenizerOptions?: {
    /**
     * Second text(s) to encode alongside each input text, passed to
     * Transformers.js as `text_pair`.
     *
     * A single string is used as the pair for every input row. An array
     * must line up one-to-one with the rows passed to
     * `computeSourceEmbeddings` (including `null` rows, whose pair is
     * dropped along with the row); a length mismatch is an error rather
     * than silently pairing texts with the wrong rows.
     */
    textPair?: string | string[];
    padding?: boolean | "max_length";
    addSpecialTokens?: boolean;
    truncation?: boolean;
    maxLength?: number;
  };
};

/**
 * Resolve `tokenizerOptions.textPair` to one pair per input row.
 *
 * A string is broadcast to every row; an array must already align
 * one-to-one with the input rows.
 *
 * @internal
 */
export function resolveTextPairs(
  textPair: string | string[],
  rowCount: number,
): string[] {
  if (typeof textPair === "string") {
    return new Array<string>(rowCount).fill(textPair);
  }
  if (!Array.isArray(textPair) || textPair.length !== rowCount) {
    throw new Error(
      `tokenizerOptions.textPair must be a string or an array with one entry per input row: expected ${rowCount} entries, got ${
        Array.isArray(textPair) ? textPair.length : typeof textPair
      }`,
    );
  }
  for (const [index, pair] of textPair.entries()) {
    if (typeof pair !== "string") {
      throw new Error(
        `tokenizerOptions.textPair[${index}] must be a string, got ${typeof pair}`,
      );
    }
  }
  return [...textPair];
}

/**
 * Build the options object handed to the Transformers.js tokenizer,
 * translating `textPair` to the `text_pair` name it actually reads.
 * Without this the option was passed through in camelCase and silently
 * ignored, so the second text never reached the model.
 *
 * @internal
 */
export function tokenizerCallOptions(
  tokenizerOptions: XenovaTransformerOptions["tokenizerOptions"],
  textPairs?: string[],
): Record<string, unknown> {
  const { textPair: _textPair, ...rest } = tokenizerOptions ?? {};
  return textPairs === undefined
    ? { ...rest }
    : // biome-ignore lint/style/useNamingConvention: Transformers.js option name.
      { ...rest, text_pair: textPairs };
}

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
    const textPair = this.#tokenizerOptions?.textPair;
    if (textPair === undefined) {
      return embedNonNullTexts(data, (texts) => this.#embed(texts));
    }
    // Pairs align with the caller's rows, so resolve them before null
    // rows are dropped; a null row's pair is dropped with the row.
    const pairs = resolveTextPairs(textPair, data.length);
    const present: string[] = [];
    const presentPairs: string[] = [];
    data.forEach((text, index) => {
      if (text != null) {
        present.push(text);
        presentPairs.push(pairs[index]);
      }
    });
    if (present.length === 0) {
      return data.map(() => null) as unknown as number[][];
    }
    const vectors = await this.#embed(present, presentPairs);
    let next = 0;
    return data.map((text) =>
      text == null ? null : vectors[next++],
    ) as number[][];
  }

  async #embed(data: string[], textPairs?: string[]): Promise<number[][]> {
    const stride = this.ndims();
    const tokenizer = this.#tokenizer!;
    const model = this.#model!;

    const inputs = await tokenizer(
      data,
      tokenizerCallOptions(this.#tokenizerOptions, textPairs),
    );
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

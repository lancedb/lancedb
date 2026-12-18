// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import type OpenAI from "openai";
import type { EmbeddingCreateParams } from "openai/resources/index";
import { Float, Float32 } from "../arrow";
import { EmbeddingFunction, embedNonNullTexts } from "./embedding_function";
import { registerBuiltIn } from "./registry";

// https://developers.openai.com/api/reference/resources/embeddings/methods/create/
const MAX_INPUTS_PER_REQUEST = 2048;
const MAX_TOKENS_PER_REQUEST = 300_000;
const MAX_TOKENS_PER_INPUT = 8192;

interface OpenAIEmbeddingItem {
  embedding?: number[] | null;
  index?: unknown;
}

function extractOrderedEmbeddings(
  data: readonly (OpenAIEmbeddingItem | null | undefined)[] | undefined,
  expectedCount: number,
): number[][] {
  if (!Array.isArray(data)) {
    throw new Error("OpenAI returned invalid embedding response data");
  }
  if (data.length !== expectedCount) {
    throw new Error(
      `OpenAI returned ${data.length} embeddings for ${expectedCount} inputs`,
    );
  }
  if (expectedCount === 0) {
    return [];
  }

  const unindexed: number[][] = [];
  let indexedCount = 0;
  for (const item of data) {
    if (item == null || !Array.isArray(item.embedding)) {
      throw new Error("OpenAI returned a missing embedding");
    }
    if (item.index !== undefined) {
      indexedCount++;
    }
    unindexed.push(item.embedding);
  }

  if (indexedCount === 0) {
    return unindexed;
  }
  if (indexedCount !== data.length) {
    throw new Error("OpenAI returned a partially indexed embedding response");
  }

  const ordered = new Array<number[] | undefined>(expectedCount);
  for (let i = 0; i < data.length; i++) {
    const index = data[i]?.index;
    if (
      typeof index !== "number" ||
      !Number.isInteger(index) ||
      index < 0 ||
      index >= expectedCount
    ) {
      throw new Error(
        `OpenAI returned an invalid embedding index: ${String(index)}`,
      );
    }
    if (ordered[index] !== undefined) {
      throw new Error(`OpenAI returned a duplicate embedding index: ${index}`);
    }
    ordered[index] = unindexed[i];
  }

  const result: number[][] = [];
  for (let i = 0; i < expectedCount; i++) {
    const embedding = ordered[i];
    if (embedding === undefined) {
      throw new Error(`OpenAI returned a missing embedding for index: ${i}`);
    }
    result.push(embedding);
  }
  return result;
}

function* embeddingBatches(texts: string[]) {
  let batch: string[] = [];
  let tokens = 0;
  for (const text of texts) {
    // Each token covers at least one UTF-8 byte. No valid input can exceed
    // the per-input limit, even when its byte length is much larger.
    const upperBound = Math.min(Buffer.byteLength(text), MAX_TOKENS_PER_INPUT);
    if (
      batch.length === MAX_INPUTS_PER_REQUEST ||
      tokens + upperBound > MAX_TOKENS_PER_REQUEST
    ) {
      yield batch;
      batch = [];
      tokens = 0;
    }
    batch.push(text);
    tokens += upperBound;
  }
  if (batch.length > 0) {
    yield batch;
  }
}

export type OpenAIOptions = {
  apiKey: string;
  model: EmbeddingCreateParams["model"];
  /** Maximum number of retries for transient errors (default: `7`). Set `0` to disable retries. */
  maxRetries?: number;
};

export class OpenAIEmbeddingFunction extends EmbeddingFunction<
  string,
  Partial<OpenAIOptions>
> {
  #openai: OpenAI;
  #modelName: OpenAIOptions["model"];

  constructor(
    optionsRaw: Partial<OpenAIOptions> = {
      model: "text-embedding-ada-002",
    },
  ) {
    super();
    const options = this.resolveVariables(optionsRaw);

    const openAIKey = options?.apiKey ?? process.env.OPENAI_API_KEY;
    if (!openAIKey) {
      throw new Error("OpenAI API key is required");
    }
    const modelName = options?.model ?? "text-embedding-ada-002";

    /**
     * @type {import("openai").default}
     */
    // eslint-disable-next-line @typescript-eslint/naming-convention
    let Openai;
    try {
      // eslint-disable-next-line @typescript-eslint/no-var-requires
      Openai = require("openai");
    } catch {
      throw new Error("please install openai@^4.24.1 using npm install openai");
    }

    const configuration = {
      apiKey: openAIKey,
    };

    this.#openai = new Openai(configuration);
    this.#modelName = modelName;
  }

  protected getSensitiveKeys(): string[] {
    return ["apiKey"];
  }

  ndims(): number {
    switch (this.#modelName) {
      case "text-embedding-ada-002":
        return 1536;
      case "text-embedding-3-large":
        return 3072;
      case "text-embedding-3-small":
        return 1536;
      default:
        throw new Error(`Unknown model: ${this.#modelName}`);
    }
  }

  embeddingDataType(): Float {
    return new Float32();
  }

  async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
    return embedNonNullTexts(data, (texts) => this.#embed(texts));
  }

  async #embed(data: string[]): Promise<number[][]> {
    const embeddings: number[][] = [];
    for (const input of embeddingBatches(data)) {
      const response = await this.#openai.embeddings.create({
        model: this.#modelName,
        input,
      });
      for (const embedding of extractOrderedEmbeddings(
        response?.data,
        input.length,
      )) {
        embeddings.push(embedding);
      }
    }
    return embeddings;
  }

  async computeQueryEmbeddings(data: string): Promise<number[]> {
    if (typeof data !== "string") {
      throw new Error("Data must be a string");
    }
    const response = await this.#openai.embeddings.create({
      model: this.#modelName,
      input: data,
    });

    return extractOrderedEmbeddings(response?.data, 1)[0];
  }
}

registerBuiltIn("openai", OpenAIEmbeddingFunction);

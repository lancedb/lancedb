// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import type OpenAI from "openai";
import type { EmbeddingCreateParams } from "openai/resources/index";
import { Float, Float32 } from "../arrow";
import {
  EmbeddingFunction,
  batchTextsByTokenBudget,
  embedNonNullTexts,
  extractOrderedEmbeddings,
  retryWithExponentialBackoff,
} from "./embedding_function";
import { registerBuiltIn } from "./registry";

// https://developers.openai.com/api/reference/resources/embeddings/methods/create/
const MAX_INPUTS_PER_REQUEST = 2048;
const MAX_TOKENS_PER_REQUEST = 300_000;
const MAX_TOKENS_PER_INPUT = 8192;

export type OpenAIOptions = {
  apiKey: string;
  model: EmbeddingCreateParams["model"];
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
    return embedNonNullTexts(data, (texts) => this.#embed(texts, 0));
  }

  /** Retry failed OpenAI requests without resending completed batches. */
  override async computeSourceEmbeddingsWithRetry(
    data: string[],
  ): Promise<number[][]> {
    return embedNonNullTexts(data, (texts) =>
      this.#embed(texts, this.maxRetries),
    );
  }

  async #embed(data: string[], maxRetries: number): Promise<number[][]> {
    const embeddings: number[][] = [];
    for (const input of batchTextsByTokenBudget(
      data,
      MAX_INPUTS_PER_REQUEST,
      MAX_TOKENS_PER_REQUEST,
      MAX_TOKENS_PER_INPUT,
    )) {
      const response = await retryWithExponentialBackoff(
        () => this.#openai.embeddings.create({ model: this.#modelName, input }),
        maxRetries,
        (error) => this.isRetryableError(error),
      );
      for (const embedding of extractOrderedEmbeddings(
        "OpenAI",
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

    return extractOrderedEmbeddings("OpenAI", response?.data, 1)[0];
  }
}

registerBuiltIn("openai", OpenAIEmbeddingFunction);

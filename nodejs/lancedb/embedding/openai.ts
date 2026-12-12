// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import type OpenAI from "openai";
import type { EmbeddingCreateParams } from "openai/resources/index";
import { Float, Float32 } from "../arrow";
import { EmbeddingFunction, embedNonNullTexts } from "./embedding_function";
import { registerBuiltIn } from "./registry";

// Maximum number of inputs the OpenAI embeddings API accepts per request.
const MAX_INPUTS_PER_REQUEST = 2048;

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
      throw new Error(
        "Install the OpenAI embedding provider with npm install openai@^4.29.2",
      );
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
    // The OpenAI embeddings endpoint accepts at most 2048 inputs per request.
    for (let start = 0; start < data.length; start += MAX_INPUTS_PER_REQUEST) {
      const response = await this.#openai.embeddings.create({
        model: this.#modelName,
        input: data.slice(start, start + MAX_INPUTS_PER_REQUEST),
      });
      for (let i = 0; i < response.data.length; i++) {
        embeddings.push(response.data[i].embedding);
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

    return response.data[0].embedding;
  }
}

registerBuiltIn("openai", OpenAIEmbeddingFunction);

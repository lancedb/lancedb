// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Float, Float32 } from "../arrow";
import {
  EmbeddingFunction,
  type FunctionOptions,
  type OrderedEmbeddingItem,
  batchTextsByTokenBudget,
  embedNonNullTexts,
  extractOrderedEmbeddings,
} from "./embedding_function";
import { registerBuiltIn } from "./registry";
import { type RetryOptions, retryWithExponentialBackoff } from "./retry";

const DEFAULT_MODEL = "voyage-3";
const DEFAULT_BASE_URL = "https://api.voyageai.com/v1";
const MAX_INPUTS_PER_REQUEST = 1000;
const MAX_TOKENS_PER_INPUT = 32_000;
const VALID_FLEXIBLE_DIMENSIONS = [256, 512, 1024, 2048] as const;

interface VoyageModelSpec {
  defaultDims: number;
  tokenLimit: number;
  flexibleDims?: boolean;
  multimodal?: boolean;
  contextual?: boolean;
}

const VOYAGE_MODELS: Record<string, VoyageModelSpec> = {
  "voyage-4": { defaultDims: 1024, tokenLimit: 320_000, flexibleDims: true },
  "voyage-4-lite": {
    defaultDims: 1024,
    tokenLimit: 1_000_000,
    flexibleDims: true,
  },
  "voyage-4-large": {
    defaultDims: 1024,
    tokenLimit: 120_000,
    flexibleDims: true,
  },
  "voyage-context-3": {
    defaultDims: 1024,
    tokenLimit: 32_000,
    flexibleDims: true,
    contextual: true,
  },
  "voyage-3.5": { defaultDims: 1024, tokenLimit: 320_000, flexibleDims: true },
  "voyage-3.5-lite": {
    defaultDims: 1024,
    tokenLimit: 1_000_000,
    flexibleDims: true,
  },
  "voyage-3-large": {
    defaultDims: 1024,
    tokenLimit: 120_000,
    flexibleDims: true,
  },
  "voyage-3": { defaultDims: 1024, tokenLimit: 120_000 },
  "voyage-3-lite": { defaultDims: 512, tokenLimit: 120_000 },
  "voyage-multimodal-3": {
    defaultDims: 1024,
    tokenLimit: 120_000,
    multimodal: true,
  },
  "voyage-multimodal-3.5": {
    defaultDims: 1024,
    tokenLimit: 320_000,
    flexibleDims: true,
    multimodal: true,
  },
  "voyage-finance-2": { defaultDims: 1024, tokenLimit: 120_000 },
  "voyage-multilingual-2": { defaultDims: 1024, tokenLimit: 120_000 },
  "voyage-law-2": { defaultDims: 1024, tokenLimit: 120_000 },
  "voyage-code-2": { defaultDims: 1536, tokenLimit: 120_000 },
  "voyage-code-3": {
    defaultDims: 1024,
    tokenLimit: 120_000,
    flexibleDims: true,
  },
};

function normalizeBaseUrl(rawUrl: string): string {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    throw new Error(`Invalid VoyageAI baseUrl: ${rawUrl}`);
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new Error(
      `VoyageAI baseUrl must use http or https protocol, got ${parsed.protocol}`,
    );
  }
  return rawUrl.replace(/\/+$/, "");
}

function validateOutputDimension(
  model: string,
  spec: VoyageModelSpec,
  outputDimension: number,
): number {
  if (!spec.flexibleDims) {
    throw new Error(`Model ${model} does not support custom outputDimension`);
  }
  if (
    !VALID_FLEXIBLE_DIMENSIONS.includes(
      outputDimension as (typeof VALID_FLEXIBLE_DIMENSIONS)[number],
    )
  ) {
    throw new Error(
      `Invalid outputDimension ${outputDimension} for ${model}. Valid options: ${VALID_FLEXIBLE_DIMENSIONS.join(", ")}`,
    );
  }
  return outputDimension;
}

interface ContextualEmbeddingDocument {
  index?: unknown;
  data?: (OrderedEmbeddingItem | null | undefined)[];
}

interface VoyageEmbeddingResponse {
  data?: (
    | OrderedEmbeddingItem
    | ContextualEmbeddingDocument
    | null
    | undefined
  )[];
}

/**
 * Configuration options for {@link VoyageAIEmbeddingFunction}.
 */
export type VoyageAIOptions = {
  /** Voyage AI API key. Defaults to `process.env.VOYAGE_API_KEY`. */
  apiKey: string;
  /** Voyage AI embedding model name. Defaults to `"voyage-3"`. */
  model: string;
  /** Output dimension for models supporting Matryoshka/flexible dimensions (256, 512, 1024, 2048). */
  outputDimension?: number;
  /** Whether to truncate inputs exceeding the model context limit. */
  truncation?: boolean;
  /** Custom base URL for the Voyage AI REST API. Defaults to `"https://api.voyageai.com/v1"`. */
  baseUrl?: string;
  /** Maximum number of retries for transient errors (default: `7`). Set `0` to disable retries. */
  maxRetries?: number;
};

const VOYAGE_OPTION_NAMES: ReadonlySet<string> = new Set<keyof VoyageAIOptions>(
  ["apiKey", "model", "outputDimension", "truncation", "baseUrl", "maxRetries"],
);

/**
 * An embedding function backed by the Voyage AI REST API.
 */
export class VoyageAIEmbeddingFunction extends EmbeddingFunction<
  string,
  Partial<VoyageAIOptions>
> {
  #apiKey: string;
  #modelName: string;
  #outputDimension?: number;
  #truncation?: boolean;
  #baseUrl: string;

  /**
   * Custom endpoints these options make the function send data to.
   */
  static endpoints(options: FunctionOptions): string[] {
    if (typeof options.baseUrl === "string") {
      const normalized = normalizeBaseUrl(options.baseUrl);
      if (normalized !== DEFAULT_BASE_URL) {
        return [normalized];
      }
    }
    return [];
  }

  constructor(
    optionsRaw: Partial<VoyageAIOptions> = {
      model: DEFAULT_MODEL,
    },
  ) {
    super();
    // Options can come from another SDK's table metadata. Ignoring an option
    // like Python's `name` could silently embed with a different model.
    const unknownOptions = Object.keys(optionsRaw).filter(
      (key) => !VOYAGE_OPTION_NAMES.has(key),
    );
    if (unknownOptions.length > 0) {
      throw new Error(
        `Unsupported VoyageAI options: ${unknownOptions.join(", ")}. ` +
          "Use Node.js VoyageAI options when restoring an embedding function.",
      );
    }
    const options = this.resolveVariables(optionsRaw);

    const apiKey = options?.apiKey ?? process.env.VOYAGE_API_KEY;
    if (typeof apiKey !== "string" || apiKey.trim().length === 0) {
      throw new Error("VoyageAI API key is required");
    }

    if (options?.baseUrl !== undefined && typeof options.baseUrl !== "string") {
      throw new Error("VoyageAI baseUrl must be a string");
    }
    if (
      options?.truncation !== undefined &&
      typeof options.truncation !== "boolean"
    ) {
      throw new Error("VoyageAI truncation must be a boolean");
    }
    if (
      options?.outputDimension !== undefined &&
      typeof options.outputDimension !== "number"
    ) {
      throw new Error("VoyageAI outputDimension must be a number");
    }

    this.#apiKey = apiKey;
    this.#modelName = options?.model ?? DEFAULT_MODEL;
    this.#outputDimension = options?.outputDimension;
    this.#truncation = options?.truncation;
    this.#baseUrl = normalizeBaseUrl(options?.baseUrl ?? DEFAULT_BASE_URL);
  }

  protected getSensitiveKeys(): string[] {
    return ["apiKey"];
  }

  #modelSpec(): VoyageModelSpec {
    const spec = VOYAGE_MODELS[this.#modelName];
    if (!spec) {
      throw new Error(`Model ${this.#modelName} not supported`);
    }
    return spec;
  }

  #isMultimodal(spec: VoyageModelSpec): boolean {
    return Boolean(spec.multimodal) || this.#modelName.includes("multimodal");
  }

  #isContextual(spec: VoyageModelSpec): boolean {
    return Boolean(spec.contextual) || this.#modelName.includes("context");
  }

  ndims(): number {
    const spec = this.#modelSpec();
    if (this.#outputDimension !== undefined) {
      return validateOutputDimension(
        this.#modelName,
        spec,
        this.#outputDimension,
      );
    }
    return spec.defaultDims;
  }

  embeddingDataType(): Float {
    return new Float32();
  }

  async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
    return embedNonNullTexts(data, (texts) => this.#embed(texts, "document"));
  }

  override async computeSourceEmbeddingsWithRetry(
    data: string[],
    options?: RetryOptions,
  ): Promise<number[][]> {
    const retryOptions: RetryOptions = {
      ...options,
      maxRetries: options?.maxRetries ?? this.maxRetries,
    };
    return embedNonNullTexts(data, (texts) =>
      this.#embed(texts, "document", retryOptions),
    );
  }

  async computeQueryEmbeddings(data: string): Promise<number[]> {
    if (typeof data !== "string") {
      throw new Error("Data must be a string");
    }
    return (await this.#embed([data], "query"))[0];
  }

  async #embed(
    texts: string[],
    inputType: "document" | "query",
    retryOptions?: RetryOptions,
  ): Promise<number[][]> {
    if (texts.length === 0) {
      return [];
    }
    const spec = this.#modelSpec();
    if (this.#outputDimension !== undefined) {
      validateOutputDimension(this.#modelName, spec, this.#outputDimension);
    }

    const embeddings: number[][] = [];
    for (const batch of batchTextsByTokenBudget(
      texts,
      MAX_INPUTS_PER_REQUEST,
      spec.tokenLimit,
      MAX_TOKENS_PER_INPUT,
    )) {
      const request = () => this.#requestBatch(batch, inputType, spec);
      const batchEmbeddings = retryOptions
        ? await retryWithExponentialBackoff(request, retryOptions)
        : await request();
      for (const embedding of batchEmbeddings) {
        embeddings.push(embedding);
      }
    }
    return embeddings;
  }

  async #requestBatch(
    batch: string[],
    inputType: "document" | "query",
    spec: VoyageModelSpec,
  ): Promise<number[][]> {
    const multimodal = this.#isMultimodal(spec);
    const contextual = !multimodal && this.#isContextual(spec);

    const endpointPath = multimodal
      ? "/multimodalembeddings"
      : contextual
        ? "/contextualizedembeddings"
        : "/embeddings";

    const body: Record<string, unknown> = {
      model: this.#modelName,
      // biome-ignore lint/style/useNamingConvention: VoyageAI REST API field name
      input_type: inputType,
    };

    if (multimodal) {
      body.inputs = batch.map((text) => ({
        content: [{ type: "text", text }],
      }));
    } else if (contextual) {
      body.inputs = batch.map((text) => [text]);
    } else {
      body.input = batch;
    }

    if (this.#outputDimension !== undefined) {
      body.output_dimension = this.#outputDimension;
    }
    if (!contextual && this.#truncation !== undefined) {
      body.truncation = this.#truncation;
    }

    const response = await fetch(`${this.#baseUrl}${endpointPath}`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        authorization: `Bearer ${this.#apiKey}`,
      },
      body: JSON.stringify(body),
    });

    if (!response.ok) {
      let detail = "";
      try {
        detail = (await response.text()).trim();
      } catch {
        detail = "";
      }
      const err = new Error(
        detail
          ? `VoyageAI API error (${response.status}): ${detail}`
          : `VoyageAI API error (${response.status})`,
      ) as Error & { status: number };
      err.status = response.status;
      throw err;
    }

    const payload = (await response.json()) as VoyageEmbeddingResponse;
    if (contextual) {
      const items = payload?.data?.map((doc) => {
        if (doc == null || typeof doc !== "object" || !("data" in doc)) {
          return undefined;
        }
        const chunkList = (doc as ContextualEmbeddingDocument).data;
        const firstChunk = Array.isArray(chunkList) ? chunkList[0] : undefined;
        return {
          index: doc.index,
          embedding: firstChunk?.embedding,
        };
      });
      return extractOrderedEmbeddings("VoyageAI", items, batch.length);
    }

    return extractOrderedEmbeddings(
      "VoyageAI",
      payload?.data as (OrderedEmbeddingItem | null | undefined)[] | undefined,
      batch.length,
    );
  }
}

registerBuiltIn("voyageai", VoyageAIEmbeddingFunction);

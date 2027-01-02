// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Float, Float32 } from "../arrow";
import {
  EmbeddingFunction,
  type FunctionOptions,
  embedNonNullTexts,
  extractOrderedEmbeddings,
} from "./embedding_function";
import { registerBuiltIn } from "./registry";

const DEFAULT_MODEL = "nomic-embed-text";
const DEFAULT_HOST = "http://localhost:11434";
// Ollama has no limit of its own, but it only responds once every input in the
// request is embedded, and Node's fetch gives up after five minutes without a
// response. Small requests keep slow CPU-only hosts under that.
const MAX_INPUTS_PER_REQUEST = 100;

// Models whose tags all share one embedding size. Ollama doesn't report the
// size until it embeds something, so other models need `dimensions` or a
// vector field that declares it.
const MODEL_DIMENSIONS: ReadonlyMap<string, number> = new Map([
  ["nomic-embed-text", 768],
  ["mxbai-embed-large", 1024],
  ["bge-m3", 1024],
  ["all-minilm", 384],
]);

/**
 * Resolve a host like Ollama's own clients do. Without a scheme, it uses http
 * and port 11434 unless the host has a port, so "ollama" and ":11434" work.
 */
function normalizeHost(host: string): string {
  const url = host.includes("://")
    ? host
    : host.replace(
        /^([^/]*?)(:\d+)?(\/.*)?$/,
        (_, name, port = ":11434", path = "") =>
          `http://${name || "localhost"}${port}${path}`,
      );
  if (!/^https?:\/\//i.test(url) || !URL.canParse(url)) {
    throw new Error(
      `Ollama host must be an http or https URL such as ${DEFAULT_HOST}, got ${host}`,
    );
  }
  return url.replace(/\/+$/, "");
}

interface OllamaEmbedResponse {
  embeddings?: (number[] | null | undefined)[];
}

/**
 * Configuration options for {@link OllamaEmbeddingFunction}.
 */
export type OllamaOptions = {
  /** Ollama embedding model name. Defaults to `"nomic-embed-text"`. */
  model: string;
  /**
   * URL of the Ollama server. Defaults to the `OLLAMA_HOST` environment
   * variable, or `"http://localhost:11434"` if it isn't set.
   */
  host?: string;
  /**
   * Output dimension. Ollama shortens embeddings to this size, so it can't be
   * larger than the model's own size.
   */
  dimensions?: number;
  /** Ollama model parameters, such as `{ num_ctx: 4096 }`. */
  options?: Record<string, unknown>;
  /**
   * How long the model stays loaded after a request, as a duration such as
   * `"10m"` or a number of seconds. Defaults to the Ollama server's setting.
   */
  keepAlive?: string | number;
};

const OLLAMA_OPTION_NAMES: ReadonlySet<string> = new Set<keyof OllamaOptions>([
  "model",
  "host",
  "dimensions",
  "options",
  "keepAlive",
]);

/**
 * An embedding function backed by an Ollama server.
 *
 * The model must already be available on the server, for example by running
 * `ollama pull nomic-embed-text`.
 */
export class OllamaEmbeddingFunction extends EmbeddingFunction<
  string,
  Partial<OllamaOptions>
> {
  #modelName: string;
  #host: string;
  #dimensions?: number;
  #options?: Record<string, unknown>;
  #keepAlive?: string | number;

  /**
   * Custom endpoints these options make the function send data to.
   */
  static endpoints(options: FunctionOptions): string[] {
    // A host from OLLAMA_HOST is the user's own, so it needs no approval.
    if (typeof options.host === "string" && options.host !== "") {
      const normalized = normalizeHost(options.host);
      if (normalized !== DEFAULT_HOST) {
        return [normalized];
      }
    }
    return [];
  }

  constructor(optionsRaw: Partial<OllamaOptions> = { model: DEFAULT_MODEL }) {
    super();
    // Options can come from another SDK's table metadata. Ignoring an option
    // like Python's `name` could silently embed with a different model.
    const unknownOptions = Object.keys(optionsRaw).filter(
      (key) => !OLLAMA_OPTION_NAMES.has(key),
    );
    if (unknownOptions.length > 0) {
      throw new Error(
        `Unsupported Ollama options: ${unknownOptions.join(", ")}. ` +
          "Use Node.js Ollama options when restoring an embedding function.",
      );
    }
    const { model, host, dimensions, options, keepAlive } =
      this.resolveVariables(optionsRaw);

    if (
      model !== undefined &&
      (typeof model !== "string" || model.trim().length === 0)
    ) {
      throw new Error("Ollama model must be a non-empty string");
    }
    if (host !== undefined && typeof host !== "string") {
      throw new Error("Ollama host must be a string");
    }
    if (
      dimensions !== undefined &&
      (!Number.isInteger(dimensions) || dimensions <= 0)
    ) {
      throw new Error("Ollama dimensions must be a positive integer");
    }
    if (
      options !== undefined &&
      (typeof options !== "object" ||
        options === null ||
        Array.isArray(options))
    ) {
      throw new Error("Ollama options must be an object");
    }
    if (
      keepAlive !== undefined &&
      typeof keepAlive !== "string" &&
      typeof keepAlive !== "number"
    ) {
      throw new Error("Ollama keepAlive must be a string or a number");
    }

    this.#modelName = model ?? DEFAULT_MODEL;
    this.#host = normalizeHost(
      host || process.env.OLLAMA_HOST?.trim() || DEFAULT_HOST,
    );
    this.#dimensions = dimensions;
    this.#options = options;
    this.#keepAlive = keepAlive;
  }

  /**
   * The number of dimensions of the embeddings, or `undefined` if the model's
   * size isn't known. In that case, set the `dimensions` option or pass `dims`
   * to `vectorField`.
   */
  ndims(): number | undefined {
    return (
      this.#dimensions ?? MODEL_DIMENSIONS.get(this.#modelName.split(":")[0])
    );
  }

  embeddingDataType(): Float {
    return new Float32();
  }

  async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
    // Like null, an empty text has no embedding. The Python SDK does the same.
    const texts = data.map((text) => (text === "" ? null : text)) as string[];
    return embedNonNullTexts(texts, (present) => this.#embed(present));
  }

  async computeQueryEmbeddings(data: string): Promise<number[]> {
    if (typeof data !== "string") {
      throw new Error("Data must be a string");
    }
    if (data === "") {
      throw new Error("Ollama can't embed an empty query");
    }
    return (await this.#embed([data]))[0];
  }

  async #embed(texts: string[]): Promise<number[][]> {
    const embeddings: number[][] = [];
    for (let i = 0; i < texts.length; i += MAX_INPUTS_PER_REQUEST) {
      const batch = texts.slice(i, i + MAX_INPUTS_PER_REQUEST);
      for (const embedding of await this.#requestBatch(batch)) {
        embeddings.push(embedding);
      }
    }

    // Ollama versions without `dimensions` support ignore it.
    const expected = this.#dimensions ?? embeddings[0]?.length;
    const mismatch = embeddings.findIndex(({ length }) => length !== expected);
    if (mismatch !== -1) {
      throw new Error(
        `Ollama returned an embedding with ${embeddings[mismatch].length} ` +
          `dimensions at index ${mismatch}, expected ${expected}`,
      );
    }
    return embeddings;
  }

  async #requestBatch(input: string[]): Promise<number[][]> {
    let response: Response;
    try {
      response = await fetch(`${this.#host}/api/embed`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        // Options that aren't set are undefined, which JSON leaves out.
        body: JSON.stringify({
          model: this.#modelName,
          input,
          dimensions: this.#dimensions,
          options: this.#options,
          // biome-ignore lint/style/useNamingConvention: Ollama REST API field name
          keep_alive: this.#keepAlive,
        }),
      });
    } catch (cause) {
      throw new Error(
        `Request to Ollama at ${this.#host} failed. Check that Ollama is running and reachable.`,
        { cause },
      );
    }

    if (!response.ok) {
      const detail = (await response.text().catch(() => "")).trim();
      throw new Error(
        detail
          ? `Ollama API error (${response.status}): ${detail}`
          : `Ollama API error (${response.status})`,
      );
    }

    const payload = (await response.json()) as OllamaEmbedResponse | null;
    const embeddings = payload?.embeddings;
    return extractOrderedEmbeddings(
      "Ollama",
      Array.isArray(embeddings)
        ? embeddings.map((embedding) => ({ embedding }))
        : undefined,
      input.length,
    );
  }
}

registerBuiltIn("ollama", OllamaEmbeddingFunction);

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { connect, embedding } from "../lancedb";
import { Field, Float32, Schema, Utf8, newVectorType } from "../lancedb/arrow";
import { UntrustedEmbeddingConfigError } from "../lancedb/embedding";
import {
  OllamaEmbeddingFunction,
  type OllamaOptions,
} from "../lancedb/embedding/ollama";
import { getRegistry } from "../lancedb/embedding/registry";

interface FetchCall {
  url: string;
  body: { model: string; input: string[] } & Record<string, unknown>;
}

function jsonResponse(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function embeddingMetadata(
  model: Record<string, unknown>,
): Map<string, string> {
  return new Map([
    [
      "embedding_functions",
      JSON.stringify([
        {
          name: "ollama",
          sourceColumn: "text",
          vectorColumn: "vector",
          model,
        },
      ]),
    ],
  ]);
}

describe("OllamaEmbeddingFunction", () => {
  const originalFetch = globalThis.fetch;
  const originalEnvHost = process.env.OLLAMA_HOST;
  let calls: FetchCall[] = [];
  let mockResponder: (call: FetchCall) => Promise<Response>;

  beforeEach(() => {
    calls = [];
    delete process.env.OLLAMA_HOST;
    // Each vector identifies its text and its position in the request.
    mockResponder = async ({ body }) =>
      jsonResponse({
        model: body.model,
        embeddings: body.input.map((text, index) => [index, text.length]),
      });
    globalThis.fetch = jest.fn(async (input, init) => {
      const call = {
        url: String(input),
        body: JSON.parse(String(init?.body)),
      };
      calls.push(call);
      return mockResponder(call);
    }) as typeof fetch;
  });

  afterEach(() => {
    globalThis.fetch = originalFetch;
    if (originalEnvHost === undefined) {
      delete process.env.OLLAMA_HOST;
    } else {
      process.env.OLLAMA_HOST = originalEnvHost;
    }
    getRegistry().reset();
  });

  it("registers as a built-in provider that needs no options", async () => {
    const func = embedding
      .getRegistry()
      .get<OllamaEmbeddingFunction>("ollama")!
      .create();

    expect(func).toBeInstanceOf(OllamaEmbeddingFunction);
    expect(func.embeddingDataType()).toBeInstanceOf(Float32);
    expect(func.ndims()).toBe(768);
    expect(await func.computeQueryEmbeddings("hello")).toEqual([0, 5]);
    expect(calls).toEqual([
      {
        url: "http://localhost:11434/api/embed",
        body: { model: "nomic-embed-text", input: ["hello"] },
      },
    ]);
  });

  it("sends every option using Ollama's field names", async () => {
    const func = new OllamaEmbeddingFunction({
      model: "embeddinggemma",
      host: "https://ollama.example.com/",
      dimensions: 2,
      // biome-ignore lint/style/useNamingConvention: Ollama model parameter
      options: { num_ctx: 4096 },
      keepAlive: "10m",
    });

    await func.computeSourceEmbeddings(["hello"]);

    expect(calls).toEqual([
      {
        url: "https://ollama.example.com/api/embed",
        body: {
          model: "embeddinggemma",
          input: ["hello"],
          dimensions: 2,
          // biome-ignore lint/style/useNamingConvention: Ollama model parameter
          options: { num_ctx: 4096 },
          // biome-ignore lint/style/useNamingConvention: Ollama REST API field name
          keep_alive: "10m",
        },
      },
    ]);
  });

  // The examples Ollama's Python client documents for OLLAMA_HOST.
  it.each([
    ["", "http://localhost:11434"],
    ["  ", "http://localhost:11434"],
    [":56789", "http://localhost:56789"],
    ["1.2.3.4", "http://1.2.3.4:11434"],
    ["1.2.3.4:56789", "http://1.2.3.4:56789"],
    ["example.com:80", "http://example.com:80"],
    ["example.com/path", "http://example.com:11434/path"],
    ["example.com:56789/path/", "http://example.com:56789/path"],
    ["[0001:002:003:0004::1]", "http://[0001:002:003:0004::1]:11434"],
    ["[0001:002:003:0004::1]:56789", "http://[0001:002:003:0004::1]:56789"],
    ["http://example.com", "http://example.com"],
    ["https://example.com:56789/", "https://example.com:56789"],
  ])("resolves OLLAMA_HOST=%j to %s", async (envHost, expected) => {
    process.env.OLLAMA_HOST = envHost;

    await new OllamaEmbeddingFunction().computeQueryEmbeddings("hello");

    expect(calls[0].url).toBe(`${expected}/api/embed`);
  });

  it("prefers the host option and doesn't store OLLAMA_HOST", async () => {
    process.env.OLLAMA_HOST = "from-env";

    const explicit = new OllamaEmbeddingFunction({ host: "gpu-box" });
    await explicit.computeQueryEmbeddings("hello");
    expect(calls[0].url).toBe("http://gpu-box:11434/api/embed");
    expect(explicit.toJSON()).toEqual({ host: "gpu-box" });

    expect(new OllamaEmbeddingFunction({ model: "a" }).toJSON()).toEqual({
      model: "a",
    });
  });

  it("reports dimensions only when they are known", () => {
    const ndims = (options: Partial<OllamaOptions>) =>
      new OllamaEmbeddingFunction(options).ndims();

    expect(ndims({ model: "all-minilm" })).toBe(384);
    expect(ndims({ model: "mxbai-embed-large:335m" })).toBe(1024);
    expect(ndims({ model: "nomic-embed-text", dimensions: 256 })).toBe(256);
    expect(ndims({ model: "my-model" })).toBeUndefined();
    expect(ndims({ model: "my-model", dimensions: 512 })).toBe(512);
  });

  it.each<[string, Record<string, unknown>, RegExp]>([
    ["empty model", { model: " " }, /model must be a non-empty string/],
    ["non-string host", { host: 11434 }, /host must be a string/],
    ["another URL scheme", { host: "ftp://ollama" }, /http or https URL/],
    ["unparsable host", { host: "my ollama" }, /http or https URL/],
    ["fractional dimensions", { dimensions: 1.5 }, /positive integer/],
    ["zero dimensions", { dimensions: 0 }, /positive integer/],
    ["array options", { options: [] }, /options must be an object/],
    ["null options", { options: null }, /options must be an object/],
    ["boolean keepAlive", { keepAlive: true }, /must be a string or a number/],
  ])("rejects %s", (_name, options, message) => {
    expect(
      () => new OllamaEmbeddingFunction(options as Partial<OllamaOptions>),
    ).toThrow(message);
  });

  it("returns null for null and empty texts without sending them", async () => {
    const func = new OllamaEmbeddingFunction();

    expect(
      await func.computeSourceEmbeddings([
        "hello",
        null as unknown as string,
        "",
        "hi",
      ]),
    ).toEqual([[0, 5], null, null, [1, 2]]);
    expect(calls.map(({ body }) => body.input)).toEqual([["hello", "hi"]]);

    calls = [];
    expect(
      await func.computeSourceEmbeddings(["", null as unknown as string]),
    ).toEqual([null, null]);
    expect(await func.computeSourceEmbeddings([])).toEqual([]);
    expect(calls).toHaveLength(0);
  });

  it("rejects queries it can't embed", async () => {
    const func = new OllamaEmbeddingFunction();

    await expect(func.computeQueryEmbeddings("")).rejects.toThrow(
      /can't embed an empty query/,
    );
    await expect(
      func.computeQueryEmbeddings(123 as unknown as string),
    ).rejects.toThrow(/must be a string/);
    expect(calls).toHaveLength(0);
  });

  it("splits large inputs into requests and keeps their order", async () => {
    mockResponder = async ({ body }) =>
      jsonResponse({ embeddings: body.input.map((text) => [Number(text)]) });
    const texts = Array.from({ length: 250 }, (_, i) => String(i));

    const embeddings =
      await new OllamaEmbeddingFunction().computeSourceEmbeddings(texts);

    expect(calls.map(({ body }) => body.input.length)).toEqual([100, 100, 50]);
    expect(embeddings).toEqual(texts.map((text) => [Number(text)]));
  });

  it.each<[string, unknown, RegExp]>([
    ["no embeddings field", {}, /invalid embedding response data/],
    ["a null payload", null, /invalid embedding response data/],
    ["too few embeddings", { embeddings: [[1]] }, /1 embeddings for 2 inputs/],
    ["a null embedding", { embeddings: [[1], null] }, /missing embedding/],
    ["an empty embedding", { embeddings: [[1], []] }, /must not be empty/],
    ["a float32 overflow", { embeddings: [[1], [1e40]] }, /finite float32/],
    [
      "mixed dimensions",
      { embeddings: [[1, 2], [3]] },
      /1 dimensions at index 1, expected 2/,
    ],
  ])("rejects a response with %s", async (_name, payload, message) => {
    mockResponder = async () => jsonResponse(payload);

    await expect(
      new OllamaEmbeddingFunction().computeSourceEmbeddings(["a", "b"]),
    ).rejects.toThrow(message);
  });

  it("rejects embeddings that ignore the requested dimensions", async () => {
    const func = new OllamaEmbeddingFunction({ dimensions: 1 });

    await expect(func.computeQueryEmbeddings("hello")).rejects.toThrow(
      /2 dimensions at index 0, expected 1/,
    );
  });

  it("surfaces Ollama errors and unreachable servers", async () => {
    const func = new OllamaEmbeddingFunction({ model: "missing" });

    mockResponder = async () =>
      jsonResponse({ error: "model 'missing' not found" }, 404);
    await expect(func.computeQueryEmbeddings("hello")).rejects.toThrow(
      /Ollama API error \(404\): .*model 'missing' not found/,
    );

    const cause = new TypeError("fetch failed");
    mockResponder = async () => {
      throw cause;
    };
    await expect(func.computeQueryEmbeddings("hello")).rejects.toMatchObject({
      message: expect.stringContaining(
        "Request to Ollama at http://localhost:11434 failed",
      ),
      cause,
    });
  });

  it("rejects options from Python table metadata before embedding", async () => {
    await expect(
      embedding
        .getRegistry()
        .parseFunctions(embeddingMetadata({ name: "bge-m3" })),
    ).rejects.toThrow(/Unsupported Ollama options: name/);
    expect(calls).toHaveLength(0);
  });

  it("only sends data to a restored custom host once it is approved", async () => {
    const registry = embedding.getRegistry();
    const metadata = embeddingMetadata({ host: "http://gpu-box:11434/" });
    const restore = async () =>
      (await registry.parseFunctions(metadata)).get("vector")!.function;

    await expect(
      (await restore()).computeQueryEmbeddings("hello"),
    ).rejects.toThrow(UntrustedEmbeddingConfigError);
    expect(calls).toHaveLength(0);

    registry.allowEndpoint("http://gpu-box:11434");
    expect(await (await restore()).computeQueryEmbeddings("hello")).toEqual([
      0, 5,
    ]);
    expect(calls[0].url).toBe("http://gpu-box:11434/api/embed");
  });

  it("trusts OLLAMA_HOST for restored functions that don't set a host", async () => {
    process.env.OLLAMA_HOST = "ollama:11434";
    const registry = embedding.getRegistry();

    for (const host of [undefined, ""]) {
      calls = [];
      const restored = await registry.parseFunctions(
        embeddingMetadata({ host }),
      );
      await restored.get("vector")!.function.computeQueryEmbeddings("hello");
      expect(calls[0].url).toBe("http://ollama:11434/api/embed");
    }

    // Without a scheme, another host still needs approval.
    const untrusted = await registry.parseFunctions(
      embeddingMetadata({ host: "gpu-box" }),
    );
    await expect(
      untrusted.get("vector")!.function.computeQueryEmbeddings("hello"),
    ).rejects.toThrow('allowEndpoint("http://gpu-box:11434")');
  });

  describe("with a table", () => {
    let tmpDir: tmp.DirResult;

    beforeEach(() => {
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
      mockResponder = async ({ body }) =>
        jsonResponse({
          embeddings: body.input.map((text) =>
            text.includes("cat") ? [1, 0] : [0, 1],
          ),
        });
    });

    afterEach(() => tmpDir.removeCallback());

    it("embeds rows and queries, including after reopening", async () => {
      const func = embedding
        .getRegistry()
        .get<OllamaEmbeddingFunction>("ollama")!
        .create({ model: "my-model", dimensions: 2 });
      const schema = embedding.LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(),
      });

      const db = await connect(tmpDir.name);
      try {
        await db.createTable("docs", [{ text: "dog" }, { text: "cat" }], {
          schema,
        });
        const table = await db.openTable("docs");
        await table.add([{ text: "" }]);

        const [hit] = await table.search("a cat").limit(1).toArray();
        expect(hit.text).toBe("cat");
        expect(await table.countRows("vector IS NULL")).toBe(1);
      } finally {
        db.close();
      }
    });

    it("takes unknown dimensions from the table schema", async () => {
      const func = embedding
        .getRegistry()
        .get<OllamaEmbeddingFunction>("ollama")!
        .create({ model: "my-model" });
      expect(() => func.vectorField()).toThrow(/ndims is required/);

      const db = await connect(tmpDir.name);
      try {
        const table = await db.createEmptyTable(
          "docs",
          new Schema([
            new Field("text", new Utf8(), true),
            new Field("vector", newVectorType(2, new Float32()), true),
          ]),
          {
            embeddingFunction: {
              function: func,
              sourceColumn: "text",
              vectorColumn: "vector",
            },
          },
        );
        await table.add([{ text: "dog" }, { text: "cat" }]);

        const [hit] = await table.search("a cat").limit(1).toArray();
        expect(hit.text).toBe("cat");
      } finally {
        db.close();
      }
    });
  });
});

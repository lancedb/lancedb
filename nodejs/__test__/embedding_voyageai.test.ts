// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { connect, embedding } from "../lancedb";
import { Float32, Utf8 } from "../lancedb/arrow";
import { UntrustedEmbeddingConfigError } from "../lancedb/embedding";
import { getRegistry } from "../lancedb/embedding/registry";
import { VoyageAIEmbeddingFunction } from "../lancedb/embedding/voyageai";

const FLOAT32_MAX = (2 - 2 ** -23) * 2 ** 127;

interface FetchCall {
  url: string;
  headers: Record<string, string>;
  body: Record<string, unknown>;
}

describe("VoyageAIEmbeddingFunction", () => {
  const originalFetch = globalThis.fetch;
  const originalEnvKey = process.env.VOYAGE_API_KEY;
  let calls: FetchCall[] = [];
  let mockResponder: (call: FetchCall) => Promise<Response>;

  beforeEach(() => {
    calls = [];
    delete process.env.VOYAGE_API_KEY;
    mockResponder = async ({ body }) => {
      const inputs = (body.input ?? body.inputs) as unknown[];
      return new Response(
        JSON.stringify({
          data: inputs.map((_, index) => ({
            index,
            embedding: [index + 0.5, index + 1.5],
          })),
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };
    globalThis.fetch = jest.fn(async (input, init) => {
      const url = typeof input === "string" ? input : input.toString();
      const headers = (init?.headers ?? {}) as Record<string, string>;
      const body = JSON.parse(String(init?.body ?? "{}")) as Record<
        string,
        unknown
      >;
      const call = { url, headers, body };
      calls.push(call);
      return mockResponder(call);
    }) as typeof fetch;
  });

  afterEach(() => {
    globalThis.fetch = originalFetch;
    if (originalEnvKey === undefined) {
      delete process.env.VOYAGE_API_KEY;
    } else {
      process.env.VOYAGE_API_KEY = originalEnvKey;
    }
    getRegistry().reset();
  });

  it("registers as a built-in provider and validates API keys", () => {
    expect(() => new VoyageAIEmbeddingFunction()).toThrow(
      /VoyageAI API key is required/i,
    );
    expect(
      () => new VoyageAIEmbeddingFunction({ apiKey: "literal-key" }),
    ).toThrow(/sensitive and cannot be set directly/i);

    const registry = embedding.getRegistry();
    registry.setVar("voyage_api_key", "   ");
    expect(
      () => new VoyageAIEmbeddingFunction({ apiKey: "$var:voyage_api_key" }),
    ).toThrow(/VoyageAI API key is required/i);

    registry.setVar("voyage_api_key", "pa-secret");
    const created = registry
      .get<VoyageAIEmbeddingFunction>("voyageai")!
      .create({
        apiKey: "$var:voyage_api_key",
        model: "voyage-3-lite",
      });
    expect(created).toBeInstanceOf(VoyageAIEmbeddingFunction);
    expect(created.ndims()).toBe(512);
    expect(created.embeddingDataType()).toBeInstanceOf(Float32);

    process.env.VOYAGE_API_KEY = "pa-env";
    const fromEnv = new VoyageAIEmbeddingFunction();
    expect(fromEnv.ndims()).toBe(1024);
  });

  it("reports model dimensions and validates outputDimension and baseUrl", () => {
    const registry = getRegistry();
    registry.setVar("voyage_api_key", "pa-test");

    expect(
      new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model: "voyage-code-2",
      }).ndims(),
    ).toBe(1536);

    expect(
      new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model: "voyage-multimodal-3.5",
        outputDimension: 512,
      }).ndims(),
    ).toBe(512);

    expect(() =>
      new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model: "voyage-3",
        outputDimension: 512,
      }).ndims(),
    ).toThrow(/does not support custom outputDimension/i);

    expect(() =>
      new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model: "voyage-4",
        outputDimension: 123,
      }).ndims(),
    ).toThrow(/Invalid outputDimension 123/i);

    expect(() =>
      new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model: "unknown-voyage-model",
      }).ndims(),
    ).toThrow(/not supported/i);

    expect(
      () =>
        new VoyageAIEmbeddingFunction({
          apiKey: "$var:voyage_api_key",
          baseUrl: "ftp://invalid.example.com",
        }),
    ).toThrow(/http or https protocol/i);
  });

  it("preserves nulls, batches by 1000 and token budget, and reorders by index", async () => {
    const registry = getRegistry();
    registry.setVar("voyage_api_key", "pa-test");
    const func = new VoyageAIEmbeddingFunction({
      apiKey: "$var:voyage_api_key",
      model: "voyage-3.5-lite",
      outputDimension: 256,
      truncation: false,
    });

    expect(
      await func.computeSourceEmbeddings([
        null as unknown as string,
        "a",
        null as unknown as string,
        "b",
      ]),
    ).toEqual([null, [0.5, 1.5], null, [1.5, 2.5]]);
    expect(calls).toHaveLength(1);
    expect(calls[0].url).toBe("https://api.voyageai.com/v1/embeddings");
    expect(calls[0].headers.authorization).toBe("Bearer pa-test");
    expect(calls[0].body).toEqual({
      model: "voyage-3.5-lite",
      input: ["a", "b"],
      // biome-ignore lint/style/useNamingConvention: VoyageAI REST API field name
      input_type: "document",
      // biome-ignore lint/style/useNamingConvention: VoyageAI REST API field name
      output_dimension: 256,
      truncation: false,
    });

    calls = [];
    expect(
      await func.computeSourceEmbeddings([
        null as unknown as string,
        null as unknown as string,
      ]),
    ).toEqual([null, null]);
    expect(calls).toHaveLength(0);

    // 2050 items -> 3 requests of 1000, 1000, 50 with out-of-order indices
    calls = [];
    mockResponder = async ({ body }) => {
      const inputs = body.input as string[];
      return new Response(
        JSON.stringify({
          data: inputs
            .map((text, index) => ({
              index,
              embedding: [Number(text.slice(4))],
            }))
            .reverse(),
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };
    const many = Array.from({ length: 2050 }, (_, i) => `row ${i}`);
    const embeddings = await func.computeSourceEmbeddings(many);
    expect(calls.map((c) => (c.body.input as string[]).length)).toEqual([
      1000, 1000, 50,
    ]);
    expect(embeddings[0]).toEqual([0]);
    expect(embeddings[999]).toEqual([999]);
    expect(embeddings[1000]).toEqual([1000]);
    expect(embeddings[2049]).toEqual([2049]);
  });

  it("supports query embeddings, multimodal models, and contextualized models", async () => {
    const registry = getRegistry();
    registry.setVar("voyage_api_key", "pa-test");

    const queryFunc = new VoyageAIEmbeddingFunction({
      apiKey: "$var:voyage_api_key",
      model: "voyage-3",
    });
    expect(await queryFunc.computeQueryEmbeddings("find docs")).toEqual([
      0.5, 1.5,
    ]);
    expect(calls[0].body.input_type).toBe("query");

    await expect(
      queryFunc.computeQueryEmbeddings(123 as unknown as string),
    ).rejects.toThrow(/Data must be a string/i);

    calls = [];
    const multimodalFunc = new VoyageAIEmbeddingFunction({
      apiKey: "$var:voyage_api_key",
      model: "voyage-multimodal-3.5",
      outputDimension: 512,
    });
    await multimodalFunc.computeSourceEmbeddings(["doc 1"]);
    expect(calls[0].url).toBe(
      "https://api.voyageai.com/v1/multimodalembeddings",
    );
    expect(calls[0].body).toEqual({
      model: "voyage-multimodal-3.5",
      // biome-ignore lint/style/useNamingConvention: VoyageAI REST API field name
      input_type: "document",
      inputs: [{ content: [{ type: "text", text: "doc 1" }] }],
      // biome-ignore lint/style/useNamingConvention: VoyageAI REST API field name
      output_dimension: 512,
    });

    calls = [];
    mockResponder = async ({ body }) => {
      const inputs = body.inputs as string[][];
      return new Response(
        JSON.stringify({
          data: inputs.map((chunk, index) => ({
            index,
            data: [{ index: 0, embedding: [chunk[0].length] }],
          })),
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };
    const contextualFunc = new VoyageAIEmbeddingFunction({
      apiKey: "$var:voyage_api_key",
      model: "voyage-context-3",
    });
    expect(
      await contextualFunc.computeSourceEmbeddings(["abc", "hello"]),
    ).toEqual([[3], [5]]);
    expect(calls[0].url).toBe(
      "https://api.voyageai.com/v1/contextualizedembeddings",
    );
    expect(calls[0].body).toEqual({
      model: "voyage-context-3",
      // biome-ignore lint/style/useNamingConvention: VoyageAI REST API field name
      input_type: "document",
      inputs: [["abc"], ["hello"]],
    });
  });

  it.each([
    ["name", "voyage-finance-2"],
    ["output_dimension", 512],
  ])(
    "rejects Python metadata containing %s before embedding",
    async (key, value) => {
      process.env.VOYAGE_API_KEY = "pa-test";
      const metadata = new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "voyageai",
              // biome-ignore lint/style/useNamingConvention: Python table metadata
              source_column: "text",
              // biome-ignore lint/style/useNamingConvention: Python table metadata
              vector_column: "vector",
              model: { [key]: value },
            },
          ]),
        ],
      ]);

      await expect(
        embedding.getRegistry().parseFunctions(metadata),
      ).rejects.toThrow(new RegExp(`Unsupported VoyageAI options.*${key}`));
      expect(calls).toHaveLength(0);
    },
  );

  it("enforces allowEndpoint for restored custom baseUrl and surfaces HTTP errors", async () => {
    const registry = embedding.getRegistry();
    registry.setVar("voyage_api_key", "pa-test");

    const untrusted = await registry.parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "voyageai",
              sourceColumn: "text",
              vectorColumn: "vector",
              model: {
                apiKey: "$var:voyage_api_key",
                baseUrl: "https://proxy.example.com/v1/",
              },
            },
          ]),
        ],
      ]),
    );
    await expect(
      untrusted.get("vector")!.function.computeQueryEmbeddings("hello"),
    ).rejects.toThrow(UntrustedEmbeddingConfigError);

    registry.allowEndpoint("https://proxy.example.com/v1");
    const trusted = await registry.parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "voyageai",
              sourceColumn: "text",
              vectorColumn: "vector",
              model: {
                apiKey: "$var:voyage_api_key",
                baseUrl: "https://proxy.example.com/v1/",
              },
            },
          ]),
        ],
      ]),
    );
    mockResponder = async () =>
      new Response("rate limit exceeded", { status: 429 });
    await expect(
      trusted.get("vector")!.function.computeQueryEmbeddings("hello"),
    ).rejects.toThrow(/VoyageAI API error \(429\): rate limit exceeded/);
    expect(calls[0].url).toBe("https://proxy.example.com/v1/embeddings");
  });

  it("returns null for empty texts without sending them", async () => {
    getRegistry().setVar("voyage_api_key", "pa-test");
    const func = new VoyageAIEmbeddingFunction({
      apiKey: "$var:voyage_api_key",
      model: "voyage-3.5-lite",
    });

    const texts = ["", "a", null, " ", "", "b"] as string[];
    expect(await func.computeSourceEmbeddings(texts)).toEqual([
      null,
      [0.5, 1.5],
      null,
      [1.5, 2.5],
      null,
      [2.5, 3.5],
    ]);
    expect(calls.map((call) => call.body.input)).toEqual([["a", " ", "b"]]);

    calls = [];
    expect(await func.computeSourceEmbeddings(["", ""])).toEqual([null, null]);
    expect(calls).toHaveLength(0);
  });

  it("stores a null vector for empty texts during table writes", async () => {
    mockResponder = async ({ body }) => {
      const inputs = body.input as string[];
      if (inputs.includes("")) {
        return new Response(
          JSON.stringify({
            detail: "Input cannot contain empty strings or empty lists",
          }),
          { status: 400 },
        );
      }
      return new Response(
        JSON.stringify({
          data: inputs.map((_, index) => ({
            index,
            embedding: new Array<number>(512).fill(0.5),
          })),
        }),
        { status: 200 },
      );
    };
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const registry = embedding.getRegistry();
      registry.setVar("voyage_api_key", "pa-test");
      const func = registry
        .get<VoyageAIEmbeddingFunction>("voyageai")!
        .create({ apiKey: "$var:voyage_api_key", model: "voyage-3-lite" });
      const schema = embedding.LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(),
      });

      const db = await connect(tmpDir.name);
      try {
        const table = await db.createTable(
          "docs",
          [{ text: "" }, { text: "created" }],
          { schema },
        );
        await table.add([{ text: "added" }, { text: "" }]);

        expect(await table.countRows()).toBe(4);
        expect(await table.countRows("text = '' AND vector IS NULL")).toBe(2);
        expect(await table.countRows("vector IS NULL")).toBe(2);
      } finally {
        db.close();
      }
    } finally {
      tmpDir.removeCallback();
    }
  });

  it("integrates with LanceSchema, createTable, and vector search", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const registry = embedding.getRegistry();
      registry.setVar("voyage_api_key", "pa-test");

      const makeVec = (lead: number) => [
        lead,
        ...new Array<number>(255).fill(0),
      ];

      mockResponder = async ({ body }) => {
        if (body.input_type === "query") {
          return new Response(
            JSON.stringify({ data: [{ index: 0, embedding: makeVec(10) }] }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        const inputs = body.input as string[];
        return new Response(
          JSON.stringify({
            data: inputs.map((text, index) => ({
              index,
              embedding: text === "target" ? makeVec(10) : makeVec(-10),
            })),
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      };

      const func = registry.get<VoyageAIEmbeddingFunction>("voyageai")!.create({
        apiKey: "$var:voyage_api_key",
        model: "voyage-3.5",
        outputDimension: 256,
      });

      const schema = embedding.LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(),
      });

      const db = await connect(tmpDir.name);
      try {
        const table = await db.createTable(
          "docs",
          [{ text: "other" }, { text: "target" }],
          { schema },
        );
        const rows = await table.search("query").limit(1).toArray();
        expect(rows).toHaveLength(1);
        expect(rows[0].text).toBe("target");
      } finally {
        db.close();
      }
    } finally {
      tmpDir.removeCallback();
    }
  });

  it.each<{ name: string; vector: unknown[]; rawJson?: boolean }>([
    { name: "empty array", vector: [] },
    { name: "NaN", vector: [Number.NaN], rawJson: true },
    { name: "+Infinity", vector: [Number.POSITIVE_INFINITY], rawJson: true },
    { name: "-Infinity", vector: [Number.NEGATIVE_INFINITY], rawJson: true },
    { name: "positive float32 overflow (1e40)", vector: [1e40] },
    { name: "negative float32 overflow (-1e40)", vector: [-1e40] },
    {
      name: "value just above FLOAT32_MAX (3.4028235e38)",
      vector: [3.4028235e38],
    },
    {
      name: "value just below -FLOAT32_MAX (-3.4028235e38)",
      vector: [-3.4028235e38],
    },
    {
      name: "value overflowing float32 rounding (3.4028236e38)",
      vector: [3.4028236e38],
    },
    {
      name: "negative value overflowing float32 rounding (-3.4028236e38)",
      vector: [-3.4028236e38],
    },
    { name: "string element", vector: ["0.5"] },
    { name: "boolean element", vector: [true] },
    { name: "null element", vector: [null] },
    { name: "undefined element", vector: [undefined], rawJson: true },
    {
      name: "sparse array hole",
      vector: [, 0.5],
      rawJson: true,
    },
  ])(
    "rejects invalid float32 coordinates ($name) across standard, multimodal, and contextual endpoints",
    async ({ vector, rawJson }) => {
      const registry = getRegistry();
      registry.setVar("voyage_api_key", "pa-test");

      const endpoints = [
        { model: "voyage-3", contextual: false },
        { model: "voyage-multimodal-3.5", contextual: false },
        { model: "voyage-context-3", contextual: true },
      ];

      for (const { model, contextual } of endpoints) {
        const func = new VoyageAIEmbeddingFunction({
          apiKey: "$var:voyage_api_key",
          model,
        });
        const payload = contextual
          ? { data: [{ index: 0, data: [{ index: 0, embedding: vector }] }] }
          : { data: [{ index: 0, embedding: vector }] };

        mockResponder = async () =>
          rawJson
            ? ({
                ok: true,
                status: 200,
                json: async () => payload,
              } as unknown as Response)
            : new Response(JSON.stringify(payload), {
                status: 200,
                headers: { "Content-Type": "application/json" },
              });

        await expect(func.computeSourceEmbeddings(["doc"])).rejects.toThrow(
          /VoyageAI returned an invalid embedding at index 0/i,
        );
        await expect(func.computeQueryEmbeddings("query")).rejects.toThrow(
          /VoyageAI returned an invalid embedding at index 0/i,
        );
      }
    },
  );

  it("accepts float32 boundary values across standard, multimodal, and contextual endpoints", async () => {
    const registry = getRegistry();
    registry.setVar("voyage_api_key", "pa-test");
    const boundaries = [
      FLOAT32_MAX,
      -FLOAT32_MAX,
      0,
      -0,
      1.401298464324817e-45,
      Number.MIN_VALUE,
    ];

    for (const { model, contextual } of [
      { model: "voyage-3", contextual: false },
      { model: "voyage-multimodal-3.5", contextual: false },
      { model: "voyage-context-3", contextual: true },
    ]) {
      const func = new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model,
      });
      mockResponder = async () => {
        const payload = contextual
          ? {
              data: [{ index: 0, data: [{ index: 0, embedding: boundaries }] }],
            }
          : { data: [{ index: 0, embedding: boundaries }] };
        return {
          ok: true,
          status: 200,
          json: async () => payload,
        } as unknown as Response;
      };

      expect(await func.computeSourceEmbeddings(["doc"])).toEqual([boundaries]);
      expect(await func.computeQueryEmbeddings("query")).toEqual(boundaries);
    }
  });

  it("rejects out-of-range VoyageAI embeddings during table writes leaving the table empty", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const registry = embedding.getRegistry();
      registry.setVar("voyage_api_key", "pa-test");

      mockResponder = async () =>
        new Response(
          JSON.stringify({
            data: [
              {
                index: 0,
                embedding: [1e40, 0.5, ...new Array<number>(254).fill(0)],
              },
            ],
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );

      const func = registry.get<VoyageAIEmbeddingFunction>("voyageai")!.create({
        apiKey: "$var:voyage_api_key",
        model: "voyage-3.5",
        outputDimension: 256,
      });

      const schema = embedding.LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(),
      });

      const db = await connect(tmpDir.name);
      try {
        const table = await db.createEmptyTable("docs", schema);
        await expect(table.add([{ text: "overflow" }])).rejects.toThrow(
          /VoyageAI returned an invalid embedding at index 0/i,
        );
        expect(await table.countRows()).toBe(0);
      } finally {
        db.close();
      }
    } finally {
      tmpDir.removeCallback();
    }
  });

  it("rejects Object.prototype property names and non-string model values", async () => {
    getRegistry().setVar("voyage_api_key", "pa-test");
    for (const model of [
      "toString",
      "constructor",
      "valueOf",
      "hasOwnProperty",
      "__proto__",
    ]) {
      const fn = new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model,
      });
      expect(() => fn.ndims()).toThrow(`Model ${model} not supported`);

      const withDim = new VoyageAIEmbeddingFunction({
        apiKey: "$var:voyage_api_key",
        model,
        outputDimension: 512,
      });
      expect(() => withDim.ndims()).toThrow(`Model ${model} not supported`);

      await expect(fn.computeQueryEmbeddings("hello")).rejects.toThrow(
        `Model ${model} not supported`,
      );
      await expect(fn.computeSourceEmbeddings(["hello"])).rejects.toThrow(
        `Model ${model} not supported`,
      );
      expect(calls).toHaveLength(0);
    }

    for (const badModel of [123, ["toString"], {}, true, null]) {
      expect(
        () =>
          new VoyageAIEmbeddingFunction({
            apiKey: "$var:voyage_api_key",
            model: badModel as unknown as string,
          }),
      ).toThrow("VoyageAI model must be a string");
    }
  });
});

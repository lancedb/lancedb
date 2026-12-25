// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

const create = jest.fn();

jest.mock("openai", () =>
  jest.fn().mockImplementation(() => ({ embeddings: { create } })),
);

import * as tmp from "tmp";
import { connect, embedding } from "../lancedb";
import { Utf8 } from "../lancedb/arrow";
import { OpenAIEmbeddingFunction } from "../lancedb/embedding/openai";
import { getRegistry } from "../lancedb/embedding/registry";

const FLOAT32_MAX = (2 - 2 ** -23) * 2 ** 127;

describe("OpenAIEmbeddingFunction", () => {
  beforeEach(() => {
    create.mockReset();
    create.mockImplementation(async ({ input }: { input: string[] }) => {
      if (input.length > 2048) {
        throw new Error("400 max 2048 inputs per request");
      }
      return { data: input.map((_, i) => ({ embedding: [i] })) };
    });
  });

  afterEach(() => {
    getRegistry().reset();
  });

  it("splits source embeddings into batches of at most 2048 inputs", async () => {
    const registry = getRegistry();
    registry.setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });
    const data = Array.from({ length: 5000 }, (_, i) => `row ${i}`);

    const embeddings = await func.computeSourceEmbeddings(data);

    expect(embeddings).toHaveLength(5000);
    expect(create.mock.calls.map(([args]) => args.input.length)).toEqual([
      2048, 2048, 904,
    ]);
  });

  it("splits at the request token limit while preserving null rows", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    // U+E000 takes three tokens in cl100k_base. 50 rows fill 300,000 tokens.
    const rows = Array<string>(50).fill("\uE000".repeat(2000));
    const texts = [...rows, null, "last"] as string[];
    const embeddings = await func.computeSourceEmbeddings(texts);

    expect(create.mock.calls.map(([args]) => args.input.length)).toEqual([
      50, 1,
    ]);
    expect(create.mock.calls[1][0].input).toEqual(["last"]);
    expect(embeddings.slice(-3)).toEqual([[49], null, [0]]);
  });

  it("returns null for null texts without sending them", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    const texts = [null, "a", null, "b"] as string[];
    expect(await func.computeSourceEmbeddings(texts)).toEqual([
      null,
      [0],
      null,
      [1],
    ]);
    expect(create.mock.calls.map(([args]) => args.input)).toEqual([["a", "b"]]);

    create.mockClear();
    expect(
      await func.computeSourceEmbeddings([null, null] as unknown as string[]),
    ).toEqual([null, null]);
    expect(create).not.toHaveBeenCalled();
  });

  it("returns null for empty texts without sending them", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    const texts = ["", "a", null, " ", "", "b"] as string[];
    expect(await func.computeSourceEmbeddings(texts)).toEqual([
      null,
      [0],
      null,
      [1],
      null,
      [2],
    ]);
    expect(create.mock.calls.map(([args]) => args.input)).toEqual([
      ["a", " ", "b"],
    ]);

    create.mockClear();
    expect(await func.computeSourceEmbeddings(["", ""])).toEqual([null, null]);
    expect(create).not.toHaveBeenCalled();
  });

  it("restores reversed and shuffled response order using item.index", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    create.mockResolvedValueOnce({
      data: [
        { index: 2, embedding: [20] },
        { index: 0, embedding: [0] },
        { index: 1, embedding: [10] },
      ],
    });
    expect(await func.computeSourceEmbeddings(["a", "b", "c"])).toEqual([
      [0],
      [10],
      [20],
    ]);

    create.mockResolvedValueOnce({
      data: [
        { index: 2, embedding: [200] },
        { index: 1, embedding: [100] },
        { index: 0, embedding: [0] },
      ],
    });
    expect(
      await func.computeSourceEmbeddings([
        null,
        "a",
        null,
        "b",
        "c",
      ] as string[]),
    ).toEqual([null, [0], null, [100], [200]]);

    create.mockClear();
    expect(await func.computeSourceEmbeddings([])).toEqual([]);
    expect(create).not.toHaveBeenCalled();
  });

  it("restores per-batch order when indices reset across multiple batches", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    create.mockImplementation(async ({ input }: { input: string[] }) => ({
      data: input
        .map((text, index) => ({
          index,
          embedding: [Number(text.slice(4))],
        }))
        .reverse(),
    }));

    const data = Array.from({ length: 2051 }, (_, i) => `row ${i}`);
    const embeddings = await func.computeSourceEmbeddings(data);

    expect(create.mock.calls.map(([args]) => args.input.length)).toEqual([
      2048, 3,
    ]);
    expect(embeddings).toHaveLength(2051);
    expect(embeddings[0]).toEqual([0]);
    expect(embeddings[2047]).toEqual([2047]);
    expect(embeddings[2048]).toEqual([2048]);
    expect(embeddings[2050]).toEqual([2050]);
  });

  it("accepts wholly unindexed responses in array order", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    create.mockResolvedValueOnce({
      data: [{ embedding: [10] }, { embedding: [20] }],
    });
    expect(await func.computeSourceEmbeddings(["a", "b"])).toEqual([
      [10],
      [20],
    ]);

    create.mockResolvedValueOnce({
      data: [{ embedding: [42] }],
    });
    expect(await func.computeQueryEmbeddings("hello")).toEqual([42]);
  });

  it.each<{
    name: string;
    data: Array<{ embedding?: number[] | null; index?: unknown }>;
    expectedError: RegExp;
  }>([
    {
      name: "too few items",
      data: [{ index: 0, embedding: [0] }],
      expectedError: /returned 1 embeddings for 2 inputs/i,
    },
    {
      name: "too many items",
      data: [
        { index: 0, embedding: [0] },
        { index: 1, embedding: [1] },
        { index: 2, embedding: [2] },
      ],
      expectedError: /returned 3 embeddings for 2 inputs/i,
    },
    {
      name: "too few unindexed items",
      data: [{ embedding: [0] }],
      expectedError: /returned 1 embeddings for 2 inputs/i,
    },
    {
      name: "duplicate indices",
      data: [
        { index: 0, embedding: [0] },
        { index: 0, embedding: [1] },
      ],
      expectedError: /duplicate embedding index: 0/i,
    },
    {
      name: "out-of-range index",
      data: [
        { index: 0, embedding: [0] },
        { index: 2, embedding: [2] },
      ],
      expectedError: /invalid embedding index: 2/i,
    },
    {
      name: "negative index",
      data: [
        { index: -1, embedding: [0] },
        { index: 0, embedding: [1] },
      ],
      expectedError: /invalid embedding index: -1/i,
    },
    {
      name: "non-integer float index",
      data: [
        { index: 0, embedding: [0] },
        { index: 1.5, embedding: [1] },
      ],
      expectedError: /invalid embedding index: 1\.5/i,
    },
    {
      name: "NaN index",
      data: [
        { index: 0, embedding: [0] },
        { index: Number.NaN, embedding: [1] },
      ],
      expectedError: /invalid embedding index: NaN/i,
    },
    {
      name: "string index",
      data: [
        { index: 0, embedding: [0] },
        { index: "1", embedding: [1] },
      ],
      expectedError: /invalid embedding index: 1/i,
    },
    {
      name: "null index",
      data: [
        { index: 0, embedding: [0] },
        { index: null, embedding: [1] },
      ],
      expectedError: /invalid embedding index: null/i,
    },
    {
      name: "partially indexed with trailing missing index",
      data: [{ index: 0, embedding: [0] }, { embedding: [1] }],
      expectedError: /partially indexed/i,
    },
    {
      name: "partially indexed with leading missing index",
      data: [{ embedding: [0] }, { index: 1, embedding: [1] }],
      expectedError: /partially indexed/i,
    },
    {
      name: "missing embedding",
      data: [{ index: 0, embedding: [0] }, { index: 1 }],
      expectedError: /missing embedding/i,
    },
    {
      name: "unindexed missing embedding",
      data: [{ embedding: [0] }, { embedding: null }],
      expectedError: /missing embedding/i,
    },
  ])("rejects $name", async ({ data, expectedError }) => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    create.mockResolvedValueOnce({ data });
    await expect(func.computeSourceEmbeddings(["a", "b"])).rejects.toThrow(
      expectedError,
    );
  });

  it("validates cardinality and index in computeQueryEmbeddings", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    create.mockResolvedValueOnce({ data: [] });
    await expect(func.computeQueryEmbeddings("hello")).rejects.toThrow(
      /returned 0 embeddings for 1 inputs/i,
    );

    create.mockResolvedValueOnce({ data: [{ index: 1, embedding: [1] }] });
    await expect(func.computeQueryEmbeddings("hello")).rejects.toThrow(
      /invalid embedding index: 1/i,
    );
    create.mockResolvedValueOnce({ data: [{ index: 0, embedding: [42] }] });
    expect(await func.computeQueryEmbeddings("hello")).toEqual([42]);

    create.mockResolvedValueOnce({ data: [{ index: 0 }] });
    await expect(func.computeQueryEmbeddings("hello")).rejects.toThrow(
      /missing embedding/i,
    );
  });

  it.each<{ name: string; vector: unknown[]; expectedError: RegExp }>([
    {
      name: "empty array",
      vector: [],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "NaN",
      vector: [Number.NaN],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "+Infinity",
      vector: [Number.POSITIVE_INFINITY],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "-Infinity",
      vector: [Number.NEGATIVE_INFINITY],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "positive float32 overflow (1e40)",
      vector: [1e40],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "negative float32 overflow (-1e40)",
      vector: [-1e40],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "value just above FLOAT32_MAX (3.4028235e38)",
      vector: [3.4028235e38],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "value just below -FLOAT32_MAX (-3.4028235e38)",
      vector: [-3.4028235e38],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "value overflowing float32 rounding (3.4028236e38)",
      vector: [3.4028236e38],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "negative value overflowing float32 rounding (-3.4028236e38)",
      vector: [-3.4028236e38],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "string element",
      vector: ["0.5"],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "boolean true element",
      vector: [true],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "boolean false element",
      vector: [false],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "null element",
      vector: [null],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "undefined element",
      vector: [undefined],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "sparse array hole",
      vector: [, 0.5],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "bigint element",
      vector: [1n],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
    {
      name: "object element",
      vector: [{}],
      expectedError: /OpenAI returned an invalid embedding at index 0/i,
    },
  ])(
    "rejects invalid float32 embedding coordinates ($name) for source and query",
    async ({ vector, expectedError }) => {
      getRegistry().setVar("openai_api_key", "sk-test");
      const func = new OpenAIEmbeddingFunction({
        apiKey: "$var:openai_api_key",
        model: "text-embedding-3-small",
      });

      // Indexed source response
      create.mockResolvedValueOnce({ data: [{ index: 0, embedding: vector }] });
      await expect(func.computeSourceEmbeddings(["a"])).rejects.toThrow(
        expectedError,
      );

      // Unindexed source response
      create.mockResolvedValueOnce({ data: [{ embedding: vector }] });
      await expect(func.computeSourceEmbeddings(["a"])).rejects.toThrow(
        expectedError,
      );

      // Query response
      create.mockResolvedValueOnce({ data: [{ index: 0, embedding: vector }] });
      await expect(func.computeQueryEmbeddings("a")).rejects.toThrow(
        expectedError,
      );
    },
  );

  it("reports logical input index on out-of-order responses and preserves index error precedence", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    create.mockResolvedValueOnce({
      data: [
        { index: 1, embedding: [Number.NaN] },
        { index: 0, embedding: [0.5] },
      ],
    });
    await expect(func.computeSourceEmbeddings(["a", "b"])).rejects.toThrow(
      /OpenAI returned an invalid embedding at index 1/i,
    );

    create.mockResolvedValueOnce({
      data: [
        { index: 0, embedding: [Number.NaN] },
        { index: 2, embedding: [0.5] },
      ],
    });
    await expect(func.computeSourceEmbeddings(["a", "b"])).rejects.toThrow(
      /invalid embedding index: 2/i,
    );

    create.mockResolvedValueOnce({
      data: [
        { index: 0, embedding: [Number.NaN] },
        { index: 0, embedding: [0.5] },
      ],
    });
    await expect(func.computeSourceEmbeddings(["a", "b"])).rejects.toThrow(
      /duplicate embedding index: 0/i,
    );
  });

  it("accepts float32 boundary values, signed zeros, and subnormals", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
    });

    const boundaries = [
      FLOAT32_MAX,
      -FLOAT32_MAX,
      0,
      -0,
      1.401298464324817e-45,
      -1.401298464324817e-45,
      Number.MIN_VALUE,
    ];
    create.mockResolvedValueOnce({
      data: [{ index: 0, embedding: boundaries }],
    });
    expect(await func.computeSourceEmbeddings(["boundary"])).toEqual([
      boundaries,
    ]);

    create.mockResolvedValueOnce({
      data: [{ index: 0, embedding: boundaries }],
    });
    expect(await func.computeQueryEmbeddings("boundary")).toEqual(boundaries);
  });

  it("stores a null vector for empty texts during table writes", async () => {
    create.mockImplementation(async ({ input }: { input: string[] }) => {
      if (input.includes("")) {
        throw new Error("400 input cannot be an empty string");
      }
      return {
        data: input.map((_, index) => ({
          index,
          embedding: new Array<number>(1536).fill(0.5),
        })),
      };
    });
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const registry = embedding.getRegistry();
      registry.setVar("openai_api_key", "sk-test");
      const func = registry.get<OpenAIEmbeddingFunction>("openai")!.create({
        apiKey: "$var:openai_api_key",
        model: "text-embedding-3-small",
      });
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

  it("rejects invalid OpenAI embeddings during table writes without mutating the table", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const registry = embedding.getRegistry();
      registry.setVar("openai_api_key", "sk-test");
      const func = registry.get<OpenAIEmbeddingFunction>("openai")!.create({
        apiKey: "$var:openai_api_key",
        model: "text-embedding-3-small",
      });
      const schema = embedding.LanceSchema({
        text: func.sourceField(new Utf8()),
        vector: func.vectorField(),
      });

      const makeVec = (lead: number) => [
        lead,
        ...new Array<number>(1535).fill(0),
      ];

      const db = await connect(tmpDir.name);
      try {
        const table = await db.createEmptyTable("docs", schema);

        create.mockResolvedValueOnce({
          data: [{ index: 0, embedding: makeVec(1e40) }],
        });
        await expect(table.add([{ text: "overflow" }])).rejects.toThrow(
          /OpenAI returned an invalid embedding at index 0/i,
        );
        expect(await table.countRows()).toBe(0);

        create.mockResolvedValueOnce({
          data: [{ index: 0, embedding: makeVec(0.5) }],
        });
        await table.add([{ text: "valid" }]);
        expect(await table.countRows()).toBe(1);

        create.mockResolvedValueOnce({
          data: [{ index: 0, embedding: makeVec(Number.NaN) }],
        });
        await expect(table.add([{ text: "nan" }])).rejects.toThrow(
          /OpenAI returned an invalid embedding at index 0/i,
        );
        expect(await table.countRows()).toBe(1);
      } finally {
        db.close();
      }
    } finally {
      tmpDir.removeCallback();
    }
  });

  it.each([
    [["name"], { name: "text-embedding-3-small" }],
    [["dim"], { dim: 256 }],
    // biome-ignore lint/style/useNamingConvention: Python table metadata
    [["base_url"], { base_url: "https://example.com/v1" }],
    [["name", "dim"], { name: "text-embedding-3-large", dim: 256 }],
  ])(
    "rejects Python metadata containing %j before embedding",
    async (keys, model) => {
      const previousApiKey = process.env.OPENAI_API_KEY;
      process.env.OPENAI_API_KEY = "sk-test";
      const metadata = new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "openai",
              // biome-ignore lint/style/useNamingConvention: Python table metadata
              source_column: "text",
              // biome-ignore lint/style/useNamingConvention: Python table metadata
              vector_column: "vector",
              model,
            },
          ]),
        ],
      ]);

      try {
        await expect(
          embedding.getRegistry().parseFunctions(metadata),
        ).rejects.toThrow(`Unsupported OpenAI options: ${keys.join(", ")}.`);
        expect(create).not.toHaveBeenCalled();
      } finally {
        if (previousApiKey === undefined) {
          delete process.env.OPENAI_API_KEY;
        } else {
          process.env.OPENAI_API_KEY = previousApiKey;
        }
      }
    },
  );
});

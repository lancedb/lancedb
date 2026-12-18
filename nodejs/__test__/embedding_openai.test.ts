// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import timers = require("node:timers/promises");

const create = jest.fn();

jest.mock("openai", () =>
  jest.fn().mockImplementation(() => ({ embeddings: { create } })),
);

import { OpenAIEmbeddingFunction } from "../lancedb/embedding/openai";
import { getRegistry } from "../lancedb/embedding/registry";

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

  describe("request retries", () => {
    beforeEach(() => {
      jest.spyOn(timers, "setTimeout").mockResolvedValue(undefined);
      getRegistry().setVar("openai_api_key", "sk-test");
    });

    afterEach(() => {
      jest.restoreAllMocks();
    });

    it("retries only the rate-limited batch and preserves row positions", async () => {
      const func = new OpenAIEmbeddingFunction({
        apiKey: "$var:openai_api_key",
      });
      const rows = Array.from({ length: 2048 }, (_, i) => String(i));
      create
        .mockResolvedValueOnce({
          data: rows.map((_, i) => ({ embedding: [i] })),
        })
        .mockRejectedValueOnce({ status: 429 });

      const result = await func.computeSourceEmbeddingsWithRetry([
        ...rows,
        null,
        "last",
      ] as string[]);

      expect(create.mock.calls.map(([args]) => args.input)).toEqual([
        rows,
        ["last"],
        ["last"],
      ]);
      expect(result.slice(-3)).toEqual([[2047], null, [0]]);
    });

    it.each([
      { status: 429, retry: true, attempts: 2 },
      { status: 400, retry: true, attempts: 1 },
      { status: 429, retry: false, attempts: 1 },
    ])(
      "makes $attempts attempts for HTTP $status with retry=$retry",
      async ({ status, retry, attempts }) => {
        const func = new OpenAIEmbeddingFunction({
          apiKey: "$var:openai_api_key",
        });
        func.maxRetries = 1;
        const error = { status };
        create.mockRejectedValue(error);
        const result = retry
          ? func.computeSourceEmbeddingsWithRetry(["row"])
          : func.computeSourceEmbeddings(["row"]);
        await expect(result).rejects.toBe(error);
        expect(create).toHaveBeenCalledTimes(attempts);
      },
    );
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
});

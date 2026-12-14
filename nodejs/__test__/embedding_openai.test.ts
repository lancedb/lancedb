// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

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
});

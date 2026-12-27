// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { type BloomFilterOptions, Index, tokenize } from "../lancedb";

describe("BloomFilter options", () => {
  it.each([
    0,
    -1,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    Number.MAX_SAFE_INTEGER + 1,
  ])("rejects invalid numberOfItems %s", (numberOfItems) => {
    expect(() => Index.bloomFilter({ numberOfItems })).toThrow(
      "numberOfItems must be a positive safe integer",
    );
  });

  it.each([
    -0.1,
    0,
    1,
    1.1,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ])("rejects invalid probability %s", (probability) => {
    expect(() => Index.bloomFilter({ probability })).toThrow(
      "probability must be finite and strictly between zero and one",
    );
  });

  it.each<BloomFilterOptions>([
    {},
    { numberOfItems: 1 },
    { numberOfItems: Number.MAX_SAFE_INTEGER },
    { probability: Number.MIN_VALUE },
    { probability: 1 - Number.EPSILON },
  ])("accepts valid options %j", (options) => {
    expect(() => Index.bloomFilter(options)).not.toThrow();
  });
});

describe("u32 option validation", () => {
  const invalidU32 = [
    -1,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    4294967296,
    4294967297,
    null as unknown as number,
  ];

  it("validates u32 options in tokenize()", async () => {
    for (const field of [
      "maxTokenLength",
      "ngramMinLength",
      "ngramMaxLength",
    ] as const) {
      for (const value of invalidU32) {
        await expect(tokenize("abcd", { [field]: value })).rejects.toThrow(
          `${field} must be an integer between 0 and 4294967295`,
        );
      }
    }

    await expect(
      tokenize("abcd", { maxTokenLength: 4294967295 }),
    ).resolves.toEqual([{ text: "abcd", position: 0 }]);
  });

  it("validates u32 options in Index vector factories", () => {
    const cases: Array<{
      name: string;
      fields: string[];
      build: (options: Record<string, number>) => Index;
    }> = [
      {
        name: "ivfPq",
        fields: [
          "numPartitions",
          "numSubVectors",
          "numBits",
          "maxIterations",
          "sampleRate",
          "targetPartitionSize",
        ],
        build: (options) => Index.ivfPq(options),
      },
      {
        name: "ivfRq",
        fields: [
          "numPartitions",
          "numBits",
          "maxIterations",
          "sampleRate",
          "targetPartitionSize",
        ],
        build: (options) => Index.ivfRq(options),
      },
      {
        name: "ivfSq",
        fields: [
          "numPartitions",
          "maxIterations",
          "sampleRate",
          "targetPartitionSize",
        ],
        build: (options) => Index.ivfSq(options),
      },
      {
        name: "ivfFlat",
        fields: [
          "numPartitions",
          "maxIterations",
          "sampleRate",
          "targetPartitionSize",
        ],
        build: (options) => Index.ivfFlat(options),
      },
      {
        name: "hnswPq",
        fields: [
          "numPartitions",
          "numSubVectors",
          "numBits",
          "maxIterations",
          "sampleRate",
          "m",
          "efConstruction",
          "targetPartitionSize",
        ],
        build: (options) => Index.hnswPq(options),
      },
      {
        name: "hnswSq",
        fields: [
          "numPartitions",
          "maxIterations",
          "sampleRate",
          "m",
          "efConstruction",
          "targetPartitionSize",
        ],
        build: (options) => Index.hnswSq(options),
      },
    ];

    for (const { fields, build } of cases) {
      for (const field of fields) {
        for (const value of invalidU32) {
          expect(() => build({ [field]: value })).toThrow(
            `${field} must be an integer between 0 and 4294967295`,
          );
        }
        expect(() => build({ [field]: 0 })).not.toThrow();
        expect(() => build({ [field]: 4294967295 })).not.toThrow();
      }
    }
  });

  it("validates u32 options in Index.fts()", () => {
    for (const field of [
      "maxTokenLength",
      "ngramMinLength",
      "ngramMaxLength",
      "blockSize",
    ] as const) {
      for (const value of invalidU32) {
        expect(() =>
          Index.fts({ [field]: value } as Record<string, number>),
        ).toThrow(`${field} must be an integer between 0 and 4294967295`);
      }
    }

    // Values that would wrap onto valid block sizes (2^32 + 128) must fail.
    expect(() => Index.fts({ blockSize: 4294967424 as 128 | 256 })).toThrow(
      "blockSize must be an integer between 0 and 4294967295",
    );
    // Valid u32 integers keep existing Rust domain checks intact.
    expect(() => Index.fts({ blockSize: 129 as 128 | 256 })).toThrow(
      "128 or 256",
    );
    expect(() => Index.fts({ blockSize: 128 })).not.toThrow();
    expect(() => Index.fts({ blockSize: 256 })).not.toThrow();
    expect(() =>
      Index.fts({
        maxTokenLength: 4294967295,
        ngramMinLength: 0,
        ngramMaxLength: 4294967295,
      }),
    ).not.toThrow();
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { Table, connect, permutationBuilder } from "../lancedb";

describe("PermutationBuilder integer validation", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    table = await db.createTable("source", [{ id: 1 }, { id: 2 }]);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  test.each([1.5, NaN, Infinity, -Infinity, -1, Number.MAX_SAFE_INTEGER + 1])(
    "rejects %s for integer options and leaves the builder reusable",
    async (value) => {
      const builder = permutationBuilder(table);
      expect(() => builder.splitRandom({ counts: [value] })).toThrow(
        RangeError,
      );
      expect(() => builder.splitRandom({ fixed: value })).toThrow(RangeError);
      expect(() => builder.splitRandom({ fixed: 1, seed: value })).toThrow(
        RangeError,
      );
      expect(() => builder.splitRandom({ fixed: 1, clumpSize: value })).toThrow(
        RangeError,
      );
      expect(() =>
        builder.splitHash({ columns: ["id"], splitWeights: [value] }),
      ).toThrow(RangeError);
      expect(() =>
        builder.splitHash({
          columns: ["id"],
          splitWeights: [1],
          discardWeight: value,
        }),
      ).toThrow(RangeError);
      expect(() => builder.splitSequential({ counts: [value] })).toThrow(
        RangeError,
      );
      expect(() => builder.splitSequential({ fixed: value })).toThrow(
        RangeError,
      );
      expect(() => builder.shuffle({ seed: value })).toThrow(RangeError);
      expect(() => builder.shuffle({ clumpSize: value })).toThrow(RangeError);

      const result = await builder
        .splitSequential({ fixed: 1 })
        .shuffle({ seed: 0 })
        .execute();
      expect(await result.countRows()).toBe(2);
    },
  );

  test("rejects zero where native execution requires positive integers", () => {
    const builder = permutationBuilder(table);
    expect(() => builder.splitRandom({ counts: [0] })).toThrow(RangeError);
    expect(() => builder.splitRandom({ fixed: 0 })).toThrow(RangeError);
    expect(() => builder.splitRandom({ fixed: 1, clumpSize: 0 })).toThrow(
      RangeError,
    );
    expect(() =>
      builder.splitHash({ columns: ["id"], splitWeights: [0] }),
    ).toThrow(RangeError);
    expect(() => builder.splitSequential({ counts: [0] })).toThrow(RangeError);
    expect(() => builder.splitSequential({ fixed: 0 })).toThrow(RangeError);
    expect(() => builder.shuffle({ clumpSize: 0 })).toThrow(RangeError);
  });

  test("captures getters once and forwards the captured values", async () => {
    const counts = [2];
    const readCount = jest.fn().mockReturnValueOnce(2).mockReturnValue(-1);
    Object.defineProperty(counts, 0, { configurable: true, get: readCount });
    const readCounts = jest
      .fn()
      .mockReturnValueOnce(counts)
      .mockReturnValue([-1]);
    const options = {
      get counts(): number[] {
        return readCounts();
      },
      get splitNames(): string[] {
        // A later option getter can mutate an array returned by an earlier getter.
        Object.defineProperty(counts, 0, { value: -1 });
        return ["all"];
      },
    };

    const result = await permutationBuilder(table)
      .splitSequential(options)
      .execute();
    expect(await result.countRows()).toBe(2);
    expect(readCounts).toHaveBeenCalledTimes(1);
    expect(readCount).toHaveBeenCalledTimes(1);
  });
});

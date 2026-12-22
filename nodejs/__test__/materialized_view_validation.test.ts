// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as vm from "node:vm";
import {
  MaterializedView,
  definitionFromJson,
} from "../lancedb/materialized_view";
import type { Table } from "../lancedb/table";

function mockView() {
  const refreshMaterializedView = jest.fn().mockResolvedValue({ version: 1 });
  const table = {
    name: "test_view",
    refreshMaterializedView,
  } as unknown as Table;
  return { view: new MaterializedView(table), refreshMaterializedView };
}

describe("MaterializedView.refresh validation", () => {
  it("captures all 7 option properties once before validation to prevent getter TOCTOU", async () => {
    const { view, refreshMaterializedView } = mockView();
    const reads = {
      full: 0,
      sourceVersion: 0,
      totalCpuMillis: 0,
      totalMemoryBytes: 0,
      totalGpuCount: 0,
      gpuClass: 0,
      gpuCount: 0,
    };

    const options = {
      get full() {
        reads.full += 1;
        return reads.full === 1;
      },
      get sourceVersion() {
        reads.sourceVersion += 1;
        return reads.sourceVersion === 1 ? 5 : -1;
      },
      get totalCpuMillis() {
        reads.totalCpuMillis += 1;
        return reads.totalCpuMillis === 1 ? 1000 : -1;
      },
      get totalMemoryBytes() {
        reads.totalMemoryBytes += 1;
        return reads.totalMemoryBytes === 1 ? 1024 : 0;
      },
      get totalGpuCount() {
        reads.totalGpuCount += 1;
        return reads.totalGpuCount === 1 ? 2 : 0xffffffff + 1;
      },
      get gpuClass() {
        reads.gpuClass += 1;
        return reads.gpuClass === 1 ? "A100" : "mutated";
      },
      get gpuCount() {
        reads.gpuCount += 1;
        return reads.gpuCount === 1 ? 1 : 0;
      },
    };

    await view.refresh(options);

    expect(reads).toEqual({
      full: 1,
      sourceVersion: 1,
      totalCpuMillis: 1,
      totalMemoryBytes: 1,
      totalGpuCount: 1,
      gpuClass: 1,
      gpuCount: 1,
    });
    expect(refreshMaterializedView).toHaveBeenCalledTimes(1);
    expect(refreshMaterializedView).toHaveBeenCalledWith(
      5,
      true,
      1000,
      1024,
      2,
      "A100",
      1,
    );
  });

  it("rejects getter values that fail on first read without re-reading", async () => {
    const { view, refreshMaterializedView } = mockView();
    let sourceVersionReads = 0;

    const options = {
      get sourceVersion() {
        sourceVersionReads += 1;
        return sourceVersionReads === 1 ? -1 : 1;
      },
    };

    await expect(view.refresh(options)).rejects.toThrow("non-negative integer");
    expect(sourceVersionReads).toBe(1);
    expect(refreshMaterializedView).not.toHaveBeenCalled();
  });

  it.each([
    null,
    [],
    [1],
    0,
    1,
    "",
    "options",
    true,
    false,
    () => undefined,
    new Date(),
    new Map(),
    new Set(),
    /mv/,
  ])("rejects non-options-object refresh values: %p", async (options) => {
    const { view, refreshMaterializedView } = mockView();
    await expect(view.refresh(options as never)).rejects.toThrow(
      new TypeError("refresh options must be an object"),
    );
    expect(refreshMaterializedView).not.toHaveBeenCalled();
  });

  it("accepts null-prototype, cross-realm, and class-instance options with prototype getters", async () => {
    const { view, refreshMaterializedView } = mockView();
    const options = Object.assign(Object.create(null), {
      full: true,
      sourceVersion: 2,
    });
    await view.refresh(options);
    expect(refreshMaterializedView).toHaveBeenCalledWith(
      2,
      true,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );

    const crossRealmOptions = vm.runInNewContext("({ full: true })");
    await view.refresh(crossRealmOptions);
    expect(refreshMaterializedView).toHaveBeenNthCalledWith(
      2,
      undefined,
      true,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );

    const taggedOptions = {
      full: true,
      [Symbol.toStringTag]: "RefreshOptions",
    };
    await view.refresh(taggedOptions);
    expect(refreshMaterializedView).toHaveBeenNthCalledWith(
      3,
      undefined,
      true,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );

    class ClassOptions {
      sourceVersionReads = 0;

      get sourceVersion(): number {
        this.sourceVersionReads += 1;
        return 5;
      }
    }
    const classOptions = new ClassOptions();
    await view.refresh(classOptions);
    expect(classOptions.sourceVersionReads).toBe(1);
    expect(refreshMaterializedView).toHaveBeenNthCalledWith(
      4,
      5,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );
  });

  it("accepts omitted or empty refresh options", async () => {
    const { view, refreshMaterializedView } = mockView();
    await view.refresh();
    await view.refresh({});
    expect(refreshMaterializedView).toHaveBeenCalledTimes(2);
    expect(refreshMaterializedView).toHaveBeenNthCalledWith(
      1,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );
    expect(refreshMaterializedView).toHaveBeenNthCalledWith(
      2,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );
  });
});

describe("definitionFromJson validation", () => {
  it("rejects non-object definitions, non-positive format numbers, and missing or non-string queries", () => {
    for (const raw of ["null", "[]", "42", '"SELECT 1"']) {
      expect(() => definitionFromJson(raw, "bad_view")).toThrow(
        "invalid stored definition",
      );
    }

    for (const format of [0, -1]) {
      expect(() =>
        definitionFromJson(
          JSON.stringify({ format, query: "SELECT 1" }),
          "bad_view",
        ),
      ).toThrow(`stored in format ${format}`);
    }

    for (const query of [undefined, null, 123, ["SELECT 1"]]) {
      expect(() =>
        definitionFromJson(JSON.stringify({ format: 1, query }), "bad_view"),
      ).toThrow("invalid stored definition");
    }

    expect(
      definitionFromJson(
        JSON.stringify({ format: 1, query: "SELECT x FROM t" }),
        "good_view",
      ),
    ).toEqual({ query: "SELECT x FROM t" });
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";

import { Connection, connect } from "../lancedb";
import {
  DEFINITION_META_KEY,
  MaterializedView,
  definitionFromMetadata,
} from "../lancedb/materialized_view";
import { experimentalFunctionsEnabled } from "../lancedb/native";

describe("materialized views", () => {
  const experimentalTest = experimentalFunctionsEnabled() ? it : it.skip;
  let tmpDir: tmp.DirResult;
  let db: Connection;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
    await db.createTable("people", [
      { name: "ada", age: 36 },
      { name: "kid", age: 7 },
      { name: "grace", age: 85 },
    ]);
  });
  afterEach(() => tmpDir.removeCallback());

  const read = (stored: string) =>
    definitionFromMetadata(new Map([[DEFINITION_META_KEY, stored]]), "v");

  it("reads stored queries and legacy layouts", () => {
    const query =
      "SELECT id, c.chunk FROM ns.docs, UNNEST(chunks) AS c WHERE id > 1";
    expect(read(`{"format":1,"query":${JSON.stringify(query)}}`).query).toBe(
      query,
    );
    const groupQuery = "SELECT name, count(*) AS n FROM people GROUP BY name";
    expect(
      read(`{"format":2,"query":${JSON.stringify(groupQuery)}}`).query,
    ).toBe(groupQuery);

    // The structured layout written before the format number reads as the
    // query it described, under either of its kind tags.
    expect(
      read(
        '{"kind":"namespaced_select","source_table":"people","source_namespace":["ns"],' +
          '"projections":[{"output":"name","expression":"`name`"},' +
          '{"output":"Shout","expression":"upper(name)"}],"filter":"age >= 18","limit":42}',
      ).query,
    ).toBe(
      "SELECT `name`, upper(name) AS `Shout` FROM ns.people WHERE age >= 18 LIMIT 42",
    );
    expect(read('{"kind":"select","source_table":"people"}').query).toBe(
      "SELECT * FROM people",
    );
    expect(
      read(
        '{"kind":"select","source_table":"people","limit":0,' +
          '"projections":[{"output":"col`1","expression":"`col``1`"}]}',
      ).query,
    ).toBe("SELECT `col``1` FROM people LIMIT 0");

    // A newer writer's layout is reported, never guessed at.
    for (const newer of [
      `{"format":3,"query":${JSON.stringify(query)}}`,
      '{"kind":"select_v3","source_table":"people"}',
    ]) {
      expect(() => read(newer)).toThrow(/cannot refresh/);
    }
  });

  it("rejects malformed stored definitions", () => {
    for (const root of ["null", "[]", "true", "1", '"select"']) {
      expect(() => read(root)).toThrow(/definition must be an object/);
    }
    for (const format of [0, -1]) {
      expect(() =>
        read(`{"format":${format},"query":"SELECT * FROM people"}`),
      ).toThrow(/cannot refresh/);
    }
    for (const stored of [
      '{"format":1,"query":null}',
      '{"format":1,"query":42}',
      '{"format":1}',
      '{"format":1,"query":""}',
      '{"format":1,"query":"   "}',
      '{"format":2,"query":""}',
    ]) {
      expect(() => read(stored)).toThrow(/query must be a non-empty string/);
    }
    for (const stored of [
      '{"kind":"select"}',
      '{"kind":"select","source_table":null}',
      '{"kind":"select","source_table":""}',
    ]) {
      expect(() => read(stored)).toThrow(
        /source_table must be a non-empty string/,
      );
    }
    for (const stored of [
      '{"kind":"namespaced_select","source_namespace":"ns","source_table":"people"}',
      '{"kind":"namespaced_select","source_namespace":[""],"source_table":"people"}',
      '{"kind":"namespaced_select","source_namespace":[1],"source_table":"people"}',
    ]) {
      expect(() => read(stored)).toThrow(
        /source_namespace must be an array of non-empty strings/,
      );
    }
    for (const stored of [
      '{"kind":"select","source_table":"people","projections":"bad"}',
      '{"kind":"select","source_table":"people","projections":[null]}',
      '{"kind":"select","source_table":"people","projections":[{"output":"id","expression":""}]}',
      '{"kind":"select","source_table":"people","projections":[{"output":"","expression":"id"}]}',
    ]) {
      expect(() => read(stored)).toThrow(
        /projections must be an array of \{expression, output\} entries/,
      );
    }
    expect(() =>
      read('{"kind":"select","source_table":"people","filter":123}'),
    ).toThrow(/filter must be a string/);
    for (const limit of [-1, -5]) {
      expect(() =>
        read(`{"kind":"select","source_table":"people","limit":${limit}}`),
      ).toThrow(/non-negative integer/);
    }
  });

  it("rejects a stored limit a number cannot carry", () => {
    const big = new Map([
      [
        DEFINITION_META_KEY,
        '{"kind":"select","source_table":"people","limit":9007199254740993}',
      ],
    ]);
    expect(() => definitionFromMetadata(big, "v")).toThrow(
      /too large to represent exactly/,
    );
  });

  experimentalTest("creates, refreshes and queries a view", async () => {
    const view = await db.createMaterializedView("adults", "people", {
      select: ["name", ["shout", "upper(name)"]],
      where: "age >= 18",
    });
    expect(view.name).toBe("adults");
    expect(await view.table().countRows()).toBe(2);

    const rows = await view.table().query().toArray();
    expect(rows.map((r) => r.shout).sort()).toEqual(["ADA", "GRACE"]);
  });

  experimentalTest("round-trips the definition", async () => {
    await db.createMaterializedView("adults", "people", {
      where: "age >= 18",
    });
    const view = await db.openMaterializedView("adults");
    const definition = await view.definition();
    expect(definition.query).toBe(
      "SELECT name, age FROM people WHERE age >= 18",
    );
  });

  experimentalTest.each([false, true])(
    "fully refreshes after an append (full=%s)",
    async (full) => {
      const view = await db.createMaterializedView("copy", "people", {
        withNoData: true,
      });
      await view.refresh();

      const people = await db.openTable("people");
      await people.add([{ name: "alan", age: 41 }]);
      const result = await view.refresh({ full });
      expect(result.mode).toBe("rebuild");
      expect(Number(result.rowsWritten)).toBe(4);
      expect(await view.table().countRows()).toBe(4);

      expect((await view.refresh()).mode).toBe("rebuild");
    },
  );

  it("forwards a forced refresh and preserves absent remote metrics", async () => {
    const view = new MaterializedView(await db.openTable("people"));
    const remoteResult = { version: 42 };
    const refresh = jest
      .spyOn(view.table(), "refreshMaterializedView")
      .mockResolvedValue(remoteResult);
    expect(await view.refresh({ full: true })).toEqual(remoteResult);
    expect(refresh).toHaveBeenCalledWith(
      undefined,
      true,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    );
    expect(
      await view.refresh({
        full: true,
        totalCpuMillis: 4000,
        totalMemoryBytes: 8_000_000_000,
        totalGpuCount: 4,
        gpuClass: "any",
        gpuCount: 2,
      }),
    ).toEqual(remoteResult);
    expect(refresh).toHaveBeenLastCalledWith(
      undefined,
      true,
      4000,
      8_000_000_000,
      4,
      "any",
      2,
    );
  });

  experimentalTest("lists views and rejects non-views", async () => {
    await db.createMaterializedView("adults", "people", {
      where: "age >= 18",
    });
    expect(await collect(db.listMaterializedViews())).toEqual(["adults"]);
    await expect(db.openMaterializedView("people")).rejects.toThrow(
      "not a materialized view",
    );
    await expect(db.dropMaterializedView("people")).rejects.toThrow(
      "not a materialized view",
    );

    await db.dropMaterializedView("adults");
    expect(await collect(db.listMaterializedViews())).toEqual([]);
  });

  experimentalTest(
    "returns a job when dropping a view asynchronously",
    async () => {
      await db.createMaterializedView("adults", "people");

      const job = await db.dropMaterializedViewAsync("adults");
      expect(job.id).toBeNull();
      expect(job.jobType).toBeNull();
      await job.wait();
      expect(await collect(db.listMaterializedViews())).toEqual([]);
    },
  );

  experimentalTest("rejects an invalid expression at create time", async () => {
    await expect(
      db.createMaterializedView("bad", "people", {
        select: [["x", "missing + 1"]],
      }),
    ).rejects.toThrow("missing");
  });

  it("rejects invalid numeric options before creating anything", async () => {
    for (const limit of [-5, 1.5, Infinity, NaN]) {
      await expect(
        db.createMaterializedView("bad", "people", { limit }),
      ).rejects.toThrow("non-negative integer");
    }
    expect(await collect(db.listMaterializedViews())).toEqual([]);
  });

  experimentalTest(
    "rejects invalid source versions before refreshing",
    async () => {
      const view = await db.createMaterializedView("copy", "people");
      for (const sourceVersion of [-1, 1.5, Infinity, NaN]) {
        await expect(view.refresh({ sourceVersion })).rejects.toThrow(
          "non-negative integer",
        );
      }
    },
  );

  experimentalTest("quotes bare select names", async () => {
    await db.createTable("odd_names", [{ "order item": "widget" }]);
    const view = await db.createMaterializedView("quoted", "odd_names", {
      select: ["order item"],
      withNoData: true,
    });
    const result = await view.refresh();
    expect(Number(result.rowsWritten)).toBe(1);
  });

  experimentalTest(
    "does not require stable row ids on the source",
    async () => {
      await db.createTable("plain", [{ x: 1 }]);
      const view = await db.createMaterializedView("v", "plain");
      expect(await view.table().countRows()).toBe(1);
    },
  );
});

async function collect<T>(items: AsyncIterable<T>): Promise<T[]> {
  const result: T[] = [];
  for await (const item of items) result.push(item);
  return result;
}

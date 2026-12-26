// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { runInNewContext } from "node:vm";
import { Catalog, DatabaseNames } from "../lancedb/catalog";
import type { Catalog as NativeCatalog } from "../lancedb/native";

function makeFakeCatalog() {
  const calls: Array<{ pageToken?: string; pageLimit?: number }> = [];
  const inner = {
    listDatabases(pageToken?: string, pageLimit?: number) {
      calls.push({ pageToken, pageLimit });
      return {};
    },
  } as unknown as NativeCatalog;
  return { catalog: new Catalog(inner), calls };
}

describe("Catalog.listDatabases validation", () => {
  it("accepts omitted options, plain objects, and cross-realm objects", () => {
    const { catalog, calls } = makeFakeCatalog();
    expect(catalog.listDatabases()).toBeInstanceOf(DatabaseNames);
    expect(catalog.listDatabases(undefined)).toBeInstanceOf(DatabaseNames);
    expect(catalog.listDatabases(Object.create(null))).toBeInstanceOf(
      DatabaseNames,
    );
    const crossRealm = runInNewContext("({ pageLimit: 5, pageToken: 'tok' })");
    expect(catalog.listDatabases(crossRealm)).toBeInstanceOf(DatabaseNames);
    expect(calls).toEqual([
      { pageToken: undefined, pageLimit: undefined },
      { pageToken: undefined, pageLimit: undefined },
      { pageToken: undefined, pageLimit: undefined },
      { pageToken: "tok", pageLimit: 5 },
    ]);
  });

  it.each([
    null,
    42,
    "limit",
    true,
    [],
    new Date(),
    new Map(),
    new Set(),
    /pattern/,
    new Error("err"),
    Promise.resolve(),
    new Uint8Array(4),
    Object("abc"),
    Object(42),
    Object.create({ pageLimit: 10 }),
  ])("rejects non-plain options value %p before native call", (bad) => {
    const { catalog, calls } = makeFakeCatalog();
    expect(() =>
      catalog.listDatabases(bad as unknown as { pageLimit?: number }),
    ).toThrow("Database list options must be a plain object");
    expect(calls).toEqual([]);
  });

  it.each([null, 123, true, {}, []])(
    "rejects non-string pageToken %p before native call",
    (badToken) => {
      const { catalog, calls } = makeFakeCatalog();
      expect(() =>
        catalog.listDatabases({
          pageToken: badToken as unknown as string,
        }),
      ).toThrow("Database list pageToken must be a string");
      expect(calls).toEqual([]);
    },
  );

  it("reads pageLimit and pageToken getters only once", () => {
    const { catalog, calls } = makeFakeCatalog();
    let limitReads = 0;
    let tokenReads = 0;
    const options = {
      get pageLimit() {
        limitReads += 1;
        return limitReads === 1 ? 10 : -1;
      },
      get pageToken() {
        tokenReads += 1;
        return tokenReads === 1 ? "cursor-1" : "mutated";
      },
    };
    catalog.listDatabases(options);
    expect(limitReads).toBe(1);
    expect(tokenReads).toBe(1);
    expect(calls).toEqual([{ pageToken: "cursor-1", pageLimit: 10 }]);
  });
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { Connection, connect, connectNamespace } from "../lancedb";

describe("cloneTable deep clone and existOk", () => {
  let tmpDir: tmp.DirResult;
  let db: Connection;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(tmpDir.name);
  });

  afterEach(() => tmpDir.removeCallback());

  it("should create an independent deep clone across latest, sourceVersion, and sourceTag", async () => {
    const v1Data = [
      { id: 1, text: "hello", vector: [1.0, 2.0] },
      { id: 2, text: "world", vector: [3.0, 4.0] },
    ];
    const source = await db.createTable("source", v1Data);
    const v1 = await source.version();
    const tags = await source.tags();
    await tags.create("v1", v1);
    await source.add([{ id: 3, text: "extra", vector: [5.0, 6.0] }]);

    const sourceUri = `${tmpDir.name}/source.lance`;
    // JavaScript callers can pass null for omitted options.
    const latest = await db.cloneTable(
      "deep_latest",
      sourceUri,
      JSON.parse('{"isShallow":false,"sourceTag":null,"existOk":null}'),
    );
    const byVersion = await db.cloneTable("deep_version", sourceUri, {
      sourceVersion: v1,
      isShallow: false,
    });
    const byTag = await db.cloneTable("deep_tag", sourceUri, {
      sourceTag: "v1",
      isShallow: false,
    });
    expect(await latest.countRows()).toBe(3);
    expect(await byVersion.countRows()).toBe(2);
    expect(await byTag.countRows()).toBe(2);

    await db.dropTable("source");

    const reopenedLatest = await db.openTable("deep_latest");
    const reopenedVersion = await db.openTable("deep_version");
    const reopenedTag = await db.openTable("deep_tag");
    expect(await reopenedLatest.countRows()).toBe(3);
    expect(await reopenedVersion.countRows()).toBe(2);
    expect(await reopenedTag.countRows()).toBe(2);

    await reopenedLatest.add([{ id: 4, text: "more", vector: [7.0, 8.0] }]);
    expect(await reopenedLatest.countRows()).toBe(4);
  });

  it.each([true, false])(
    "should support existOk for cloneTable (isShallow=%s)",
    async (isShallow) => {
      await db.createTable("source", [{ id: 1 }]);
      const sourceUri = `${tmpDir.name}/source.lance`;

      const cloned = await db.cloneTable("target", sourceUri, {
        isShallow,
        existOk: true,
      });
      await cloned.add([{ id: 2 }]);
      const version = await cloned.version();

      await expect(
        db.cloneTable("target", sourceUri, { isShallow }),
      ).rejects.toThrow(/already exists/i);

      const kept = await db.cloneTable("target", "missing-source.lance", {
        isShallow,
        existOk: true,
      });
      expect(await kept.version()).toBe(version);
      expect(await kept.countRows()).toBe(2);
    },
  );
});

describe("cloneTable namespaces", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => tmpDir.removeCallback());

  it("should support cloneTable in child namespaces and via connectNamespace", async () => {
    const db = await connect(tmpDir.name);
    await db.createTable("source", [{ id: 1 }, { id: 2 }]);
    const sourceUri = `${tmpDir.name}/source.lance`;
    await db.createNamespace(["child"]);

    const childDeep = await db.cloneTable("child_deep", sourceUri, {
      targetNamespacePath: ["child"],
      isShallow: false,
      existOk: true,
    });
    expect(await childDeep.countRows()).toBe(2);

    const keptChild = await db.cloneTable(
      "child_deep",
      "missing-source.lance",
      {
        targetNamespacePath: ["child"],
        isShallow: false,
        existOk: true,
      },
    );
    expect(await keptChild.countRows()).toBe(2);

    const nsDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const nsDb = await connectNamespace("dir", { root: nsDir.name });
      await nsDb.createTable("src", [{ id: 10 }, { id: 20 }]);
      const nsSourceUri = `${nsDir.name}/src.lance`;

      const shallow = await nsDb.cloneTable("ns_shallow", nsSourceUri, {
        isShallow: true,
      });
      expect(await shallow.countRows()).toBe(2);

      const deep = await nsDb.cloneTable("ns_deep", nsSourceUri, {
        isShallow: false,
      });
      expect(await deep.countRows()).toBe(2);

      await expect(
        nsDb.cloneTable("ns_deep", nsSourceUri, { isShallow: false }),
      ).rejects.toThrow(/already exists/i);

      const kept = await nsDb.cloneTable("ns_deep", "missing-source.lance", {
        isShallow: false,
        existOk: true,
      });
      expect(await kept.countRows()).toBe(2);

      await nsDb.dropTable("src");
      const reopenedDeep = await nsDb.openTable("ns_deep");
      expect(await reopenedDeep.countRows()).toBe(2);
    } finally {
      nsDir.removeCallback();
    }
  });
});

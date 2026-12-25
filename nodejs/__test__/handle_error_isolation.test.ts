// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { LanceError } from "../lancedb";
import { originalNative } from "../lancedb/errors";
import { Tags } from "../lancedb/native.js";

type LanceDbModule = typeof import("../lancedb");

async function captureRejection(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  throw new Error("Expected promise to reject");
}

describe("native handle error isolation", () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "lancedb-handle-iso-"));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it("keeps first-load error subclasses on bound handles after another load initializes", async () => {
    let firstLoad!: LanceDbModule;
    jest.isolateModules(() => {
      firstLoad = require("../lancedb") as LanceDbModule;
    });

    const db1 = await firstLoad.connect(tmpDir);
    const table1 = await db1.createTable("items", [
      { id: 1, name: "a" },
      { id: 2, name: "b" },
    ]);
    await table1.add([{ id: 3, name: "c" }]);

    // Acquire all native-backed handles from firstLoad BEFORE secondLoad initializes.
    const tags1 = await table1.tags();
    const merge1 = table1
      .mergeInsert("nonexistent_join_key")
      .whenMatchedUpdateAll();
    const perm1 = firstLoad.permutationBuilder(table1).splitHash({
      columns: ["nonexistent_column"],
      splitWeights: [1, 1],
    });
    const reranker1 = await firstLoad.rerankers.RRFReranker.create();
    await db1.createTable("to_drop", [{ id: 1 }]);
    const job1 = await db1.dropTableAsync("to_drop");
    await job1.wait();
    const oauth1 = new firstLoad.OAuthSession({
      issuerUrl: "http://127.0.0.1:1",
      clientId: "test-client",
      scopes: ["openid"],
      flow: firstLoad.OAuthFlowType.DeviceCode,
      tokenCache: { cacheDir: path.join(tmpDir, "oauth-cache") },
    });

    const deltaDir = path.join(tmpDir, "delta-db");
    const deltaDb1 = await firstLoad.connect(deltaDir);
    const deltaTable1 = await deltaDb1.createTable("delta_items", [{ id: 1 }]);
    await deltaTable1.add([{ id: 2 }]);
    const delta1 = await deltaTable1.delta(1, 2);

    // Initialize a second isolated SDK load that replaces native prototype wrappers.
    let secondLoad!: LanceDbModule;
    jest.isolateModules(() => {
      secondLoad = require("../lancedb") as LanceDbModule;
    });

    const assertOwnedByFirstLoad = (error: unknown) => {
      expect(error).toBeInstanceOf(firstLoad.LanceError);
      expect(error).not.toBeInstanceOf(secondLoad.LanceError);
      expect(error).not.toBeInstanceOf(LanceError);
    };

    // Tags: both unpatched (getVersion) and patched (create, update) methods.
    assertOwnedByFirstLoad(
      await captureRejection(tags1.getVersion("missing-tag")),
    );
    assertOwnedByFirstLoad(
      await captureRejection(tags1.create("bad-version-tag", 999999)),
    );
    assertOwnedByFirstLoad(
      await captureRejection(tags1.update("missing-tag", 1)),
    );

    // MergeInsertBuilder
    assertOwnedByFirstLoad(
      await captureRejection(merge1.execute([{ id: 1, name: "x" }])),
    );

    // PermutationBuilder
    assertOwnedByFirstLoad(await captureRejection(perm1.execute()));

    // RRFReranker
    const badBatch = firstLoad.makeArrowTable([{ id: 1 }]).batches[0];
    assertOwnedByFirstLoad(
      await captureRejection(
        reranker1.rerankHybrid("query", badBatch, badBatch),
      ),
    );

    // Job
    assertOwnedByFirstLoad(await captureRejection(job1.events()));

    // OAuthSession
    assertOwnedByFirstLoad(await captureRejection(oauth1.login()));

    // TableDelta (remove backing files so reading the delta fails natively)
    fs.rmSync(deltaDir, { recursive: true, force: true });
    assertOwnedByFirstLoad(
      await captureRejection(delta1.insertedRows().next()),
    );
  });

  it("closes a handle with running calls after another load initializes", async () => {
    let firstLoad!: LanceDbModule;
    jest.isolateModules(() => {
      firstLoad = require("../lancedb") as LanceDbModule;
    });
    const db = await firstLoad.connect(tmpDir);
    const table = await db.createTable("items", [{ id: 1 }]);
    jest.isolateModules(() => {
      require("../lancedb");
    });

    const counting = table.countRows();
    table.close();
    await expect(table.countRows()).rejects.toThrow("Table items is closed");
    await expect(counting).resolves.toBe(1);
  });

  it("does not stack Tags.prototype wrappers across repeated SDK loads", async () => {
    const loads: LanceDbModule[] = [];
    const underlyingLists: unknown[] = [];
    const underlyingCreates: unknown[] = [];
    const underlyingUpdates: unknown[] = [];

    for (let i = 0; i < 3; i += 1) {
      let mod!: LanceDbModule;
      jest.isolateModules(() => {
        mod = require("../lancedb") as LanceDbModule;
      });
      loads.push(mod);
      underlyingLists.push(originalNative(Tags.prototype.list));
      underlyingCreates.push(originalNative(Tags.prototype.create));
      underlyingUpdates.push(originalNative(Tags.prototype.update));
    }

    expect(underlyingLists[1]).toBe(underlyingLists[0]);
    expect(underlyingLists[2]).toBe(underlyingLists[0]);
    expect(underlyingCreates[1]).toBe(underlyingCreates[0]);
    expect(underlyingCreates[2]).toBe(underlyingCreates[0]);
    expect(underlyingUpdates[1]).toBe(underlyingUpdates[0]);
    expect(underlyingUpdates[2]).toBe(underlyingUpdates[0]);

    // Patched behavior (own enumerable TagContents fields + version validation)
    // remains intact on both the earliest and latest SDK loads.
    const db = await loads[2].connect(tmpDir);
    const table = await db.createTable("tagged", [{ id: 1 }]);
    const tags = await table.tags();
    await tags.create("v1", 1);

    const listed = await tags.list();
    expect(Object.keys(listed.v1).sort()).toEqual(["manifestSize", "version"]);
    expect(listed.v1.version).toBe(1);

    await expect(tags.create("bad", -1)).rejects.toThrow(
      "version must be a non-negative integer",
    );
    await expect(tags.update("v1", 1.5)).rejects.toThrow(
      "version must be a non-negative integer",
    );
  });
});

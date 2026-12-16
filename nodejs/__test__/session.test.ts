// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { Session, connect } from "../lancedb";

describe("Session", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("should configure cache sizes and work with database operations", async () => {
    // Create session with small cache limits for testing
    const indexCacheSize = BigInt(1024 * 1024); // 1MB
    const metadataCacheSize = BigInt(512 * 1024); // 512KB

    const session = new Session(indexCacheSize, metadataCacheSize);

    // Record initial cache state
    const initialCacheSize = session.sizeBytes();
    const initialCacheItems = session.approxNumItems();

    // Test session works with database connection
    const db = await connect({ uri: tmpDir.name, session: session });

    // Create and use a table to exercise the session
    const data = Array.from({ length: 100 }, (_, i) => ({
      id: i,
      text: `item ${i}`,
    }));
    const table = await db.createTable("test", data);
    const results = await table.query().limit(5).toArray();

    expect(results).toHaveLength(5);

    // Verify cache usage increased after operations
    const finalCacheSize = session.sizeBytes();
    const finalCacheItems = session.approxNumItems();

    expect(finalCacheSize).toBeGreaterThan(initialCacheSize); // Cache should have grown
    expect(finalCacheItems).toBeGreaterThanOrEqual(initialCacheItems); // Items should not decrease
    expect(initialCacheSize).toBeLessThan(indexCacheSize + metadataCacheSize); // Within limits
  });

  it("should forward session passed via positional connect(uri, options, session)", async () => {
    const indexCacheSize = BigInt(1024 * 1024);
    const metadataCacheSize = BigInt(512 * 1024);
    const session = new Session(indexCacheSize, metadataCacheSize);
    const initialCacheSize = session.sizeBytes();
    const initialCacheItems = session.approxNumItems();

    const db = await connect(tmpDir.name, {}, session);
    const data = Array.from({ length: 100 }, (_, i) => ({
      id: i,
      text: `item ${i}`,
    }));
    const table = await db.createTable("test_positional", data);
    const results = await table.query().limit(5).toArray();

    expect(results).toHaveLength(5);
    expect(session.sizeBytes()).toBeGreaterThan(initialCacheSize);
    expect(session.approxNumItems()).toBeGreaterThan(initialCacheItems);
  });

  it("should forward session passed via connect(uri, undefined, session)", async () => {
    const session = new Session(BigInt(1024 * 1024), BigInt(512 * 1024));
    const initialCacheSize = session.sizeBytes();
    const initialCacheItems = session.approxNumItems();

    const db = await connect(tmpDir.name, undefined, session);
    const table = await db.createTable("test_undef_opts", [
      { id: 1, text: "a" },
    ]);
    await table.query().toArray();

    expect(session.sizeBytes()).toBeGreaterThan(initialCacheSize);
    expect(session.approxNumItems()).toBeGreaterThan(initialCacheItems);
  });

  it("should preserve options.session when positional session is omitted", async () => {
    const session = new Session(BigInt(1024 * 1024), BigInt(512 * 1024));
    const initialCacheSize = session.sizeBytes();
    const initialCacheItems = session.approxNumItems();

    const db = await connect(tmpDir.name, { session });
    const table = await db.createTable("test_opts_session", [
      { id: 1, text: "a" },
    ]);
    await table.query().toArray();

    expect(session.sizeBytes()).toBeGreaterThan(initialCacheSize);
    expect(session.approxNumItems()).toBeGreaterThan(initialCacheItems);
  });

  it("should forward session passed as second argument connect(uri, session)", async () => {
    const session = new Session(BigInt(1024 * 1024), BigInt(512 * 1024));
    const initialCacheSize = session.sizeBytes();
    const initialCacheItems = session.approxNumItems();

    const db = await connect(tmpDir.name, session);
    const table = await db.createTable("test_second_arg", [
      { id: 1, text: "a" },
    ]);
    await table.query().toArray();

    expect(session.sizeBytes()).toBeGreaterThan(initialCacheSize);
    expect(session.approxNumItems()).toBeGreaterThan(initialCacheItems);
  });

  it("should preserve prototype storageOptions getter when positional session is passed", async () => {
    const session = new Session(BigInt(1024 * 1024), BigInt(512 * 1024));
    const initialCacheSize = session.sizeBytes();
    let getterCalls = 0;

    class OptionsWithGetter {
      get storageOptions(): Record<string, string> {
        getterCalls += 1;
        return { timeout: "60s" };
      }
    }

    const db = await connect(tmpDir.name, new OptionsWithGetter(), session);
    const table = await db.createTable("test_getter_opts", [
      { id: 1, text: "a" },
    ]);
    await table.query().toArray();

    expect(getterCalls).toBe(1);
    expect(session.sizeBytes()).toBeGreaterThan(initialCacheSize);
  });

  it("should reject negative and out-of-range BigInt cache sizes", () => {
    expect(() => new Session(-1024n, 1024n)).toThrow(
      /indexCacheSizeBytes cannot be negative/,
    );
    expect(() => new Session(1024n, -1n)).toThrow(
      /metadataCacheSizeBytes cannot be negative/,
    );
    expect(() => new Session(1n << 64n, 1024n)).toThrow(
      /indexCacheSizeBytes is too large/,
    );
    expect(() => new Session(1024n, 1n << 64n)).toThrow(
      /metadataCacheSizeBytes is too large/,
    );

    const zeroSession = new Session(0n, 0n);
    expect(zeroSession.approxNumItems()).toBe(0);
    expect(zeroSession.sizeBytes()).toBeGreaterThanOrEqual(0n);
  });
});

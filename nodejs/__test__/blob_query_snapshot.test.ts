// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";

import { Index, type Table, blob, connect } from "../lancedb";
import {
  Field,
  FixedSizeList,
  Float32,
  Int32,
  Schema,
  Utf8,
} from "../lancedb/arrow";
import {
  LanceSchema,
  TextEmbeddingFunction,
  register,
} from "../lancedb/embedding";
import type { Table as NativeTable } from "../lancedb/native";
import type { VectorQuery } from "../lancedb/query";

@register("blob-query-snapshot-test")
class SnapshotEmbedding extends TextEmbeddingFunction {
  ndims() {
    return 2;
  }
  async generateEmbeddings(texts: string[]) {
    return texts.map(() => [0.1, 0.1]);
  }
}

describe("embedded Blob query snapshots", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;
  let experiment: Table;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  async function openBranchTables(useEmbeddings = false) {
    const db = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const fields = [
      new Field("id", new Int32(), false),
      new Field("label", new Utf8(), false),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        false,
      ),
      blob("image"),
    ];
    const model = new SnapshotEmbedding();
    const embeddingMetadata = useEmbeddings
      ? LanceSchema({ label: model.sourceField(), vector: model.vectorField() })
          .metadata
      : undefined;
    const schema = new Schema(fields, embeddingMetadata);
    const row = (id: number, label: string, vector: number[]) => ({
      id,
      label,
      vector,
      image: Buffer.from(label),
    });
    table = await db.createTable("docs", [row(0, "common", [0.9, 0.9])], {
      schema,
    });
    experiment = await (await table.branches()).create("experiment");
    for (const [handle, name, id] of [
      [table, "main", 100],
      [experiment, "experiment", 10],
    ] as const) {
      await handle.add([
        row(id, name + "-image-a", [0.1, 0.1]),
        row(id + 1, name + "-image-b", [0.2, 0.2]),
      ]);
      await handle.createIndex("label", { config: Index.fts() });
    }
    const version = await table.version();
    expect(await experiment.version()).toBe(version);
    await (await experiment.tags()).create("exp-query", version);
  }

  afterEach(() => {
    table?.close();
    experiment?.close();
    tmpDir?.removeCallback();
  });

  function switchAfterSnapshot() {
    const { inner } = table as unknown as { inner: NativeTable };
    const querySnapshot = inner.querySnapshot.bind(inner);
    return jest
      .spyOn(inner, "querySnapshot")
      .mockImplementationOnce(async () => {
        // This schedules a real checkout after capturing a real snapshot.
        // Query execution and Blob fetches still go through the native engine.
        const snapshot = await querySnapshot();
        await table.checkout("exp-query");
        expect(table.currentBranch()).toBe("experiment");
        expect(await table.version()).toBe(await snapshot.version());
        return snapshot;
      });
  }

  const shapes = {
    scan: (table: Table) => table.query().where("id > 0").limit(2),
    vector: (table: Table) =>
      table.query().where("id > 0").nearestTo([0.1, 0.1]).limit(2),
    "promised vector": (table: Table) =>
      table
        .query()
        .where("id > 0")
        .nearestTo(Promise.resolve([0.1, 0.1]))
        .limit(2),
    "vector batch": (table: Table) =>
      table
        .query()
        .where("id > 0")
        .nearestTo([0.1, 0.1])
        .addQueryVector(Promise.resolve([0.2, 0.2]))
        .limit(1),
    "full-text": (table: Table) =>
      table.query().fullTextSearch("image", { columns: "label" }).limit(2),
    hybrid: (table: Table) =>
      table
        .query()
        .where("id > 0")
        .nearestTo([0.1, 0.1])
        .fullTextSearch("image", { columns: "label" })
        .limit(2),
    "automatic full-text": (table: Table) =>
      table.search("image").where("id > 0").limit(2),
    "automatic vector": (table: Table) =>
      table.search("image").where("id > 0").limit(2),
    "text-to-vector": (table: Table) =>
      table.search("image", "vector").where("id > 0").limit(2),
    "text-to-hybrid": (table: Table) =>
      table.search("image", "hybrid").where("id > 0").limit(2),
    "text-to-vector batch": (table: Table) =>
      (table.search("image", "vector") as VectorQuery)
        .where("id > 0")
        .addQueryVector(Promise.resolve([0.2, 0.2]))
        .limit(1),
    take: (table: Table) => table.takeOffsets([1, 2]),
  };

  async function read(query: ReturnType<(typeof shapes)[keyof typeof shapes]>) {
    const rows = await query.toArray({ blobMode: "bytes", maxBatchLength: 1 });
    return rows
      .map(({ id, label, payload, _rowid }) => ({
        id,
        label,
        bytes: Buffer.from(payload).toString(),
        rowId: _rowid,
      }))
      .sort((a, b) => a.id - b.id);
  }

  it.each(Object.entries(shapes))(
    "uses one branch for rows and bytes in %s",
    async (kind, build) => {
      await openBranchTables(
        kind === "automatic vector" || kind.startsWith("text-to-"),
      );
      // Both branches reuse the same numeric versions and row IDs. The query
      // projects a Blob alias and uses small batches; it need not read all fields.
      const configure = (handle: Table) =>
        build(handle)
          .select({ id: "id", label: "label", payload: "image" })
          .withRowId();
      const before = await read(configure(table));
      const otherBranch = await read(configure(experiment));
      expect(before.map((row) => row.id)).toEqual([100, 101]);
      expect(otherBranch.map((row) => row.id)).toEqual([10, 11]);
      expect(before.map((row) => row.rowId)).toEqual(
        otherBranch.map((row) => row.rowId),
      );
      expect(before.every((row) => row.label === row.bytes)).toBe(true);
      expect(otherBranch.every((row) => row.label === row.bytes)).toBe(true);

      const switched = switchAfterSnapshot();
      const query = configure(table);
      expect(await read(query)).toEqual(before);
      expect(switched).toHaveBeenCalledTimes(1);
      expect(table.currentBranch()).toBe("experiment");
      expect(await read(query)).toEqual(otherBranch);
      switched.mockRestore();
    },
  );

  it("stays on the starting snapshot after switching away and back during execution", async () => {
    await openBranchTables();
    const switched = switchAfterSnapshot();
    const query = table
      .query()
      .select(["id", "label", "image"])
      .where("id > 0");
    const execution = query as unknown as {
      nativeExecute: (...args: unknown[]) => Promise<unknown>;
    };
    const nativeExecute = execution.nativeExecute.bind(query);
    jest
      .spyOn(execution, "nativeExecute")
      .mockImplementationOnce(async (...args) => {
        const iterator = await nativeExecute(...args);
        expect(table.currentBranch()).toBe("experiment");
        await table.checkoutLatest();
        return iterator;
      });

    const rows = await query.toArray({ blobMode: "bytes" });
    expect(table.currentBranch()).toBeNull();
    expect(
      rows.map((row) => [row.id, row.label, Buffer.from(row.image).toString()]),
    ).toEqual([
      [100, "main-image-a", "main-image-a"],
      [101, "main-image-b", "main-image-b"],
    ]);
    expect(rows[0]._rowid).toBeUndefined();
    expect(switched).toHaveBeenCalledTimes(1);
  });

  it("leaves descriptors and cursor pages unchanged", async () => {
    await openBranchTables();
    const original = await table.query().where("id > 0").toArray();
    expect(original[0].image).toHaveProperty("size");
    const make = () =>
      table.query().orderBy({ columnName: "id", ascending: true }).paginate(1);
    const first = await make().toPage();
    expect(first.toArray()[0].image).toHaveProperty("size");
    expect(first.nextPageToken).toBeDefined();
    await expect(make().toArrow({ blobMode: "bytes" })).rejects.toThrow(
      /paginated queries require/,
    );
  });
});

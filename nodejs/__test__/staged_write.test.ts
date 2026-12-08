// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { tableFromArrays } from "apache-arrow";
import * as tmp from "tmp";
import { StagedWrite, connect } from "../lancedb";

test("staged write reopens across table handles and keeps the overwrite schema", async () => {
  const dir = tmp.dirSync({ unsafeCleanup: true });
  try {
    const db = await connect(dir.name);
    const table = await db.createTable("items", [{ id: 1 }]);
    const write = await table.beginWrite("overwrite");
    expect(write).toBeInstanceOf(StagedWrite);
    expect(typeof write.id).toBe("string");

    const workerDb = await connect(dir.name);
    const workerTable = await workerDb.openTable("items");
    const worker = await workerTable.openWrite(write.id);
    await expect(worker.add([])).resolves.toBeUndefined();
    await expect(write.commit()).rejects.toThrow("no staged rows");
    const rows = tableFromArrays({ value: ["staged"] });
    await expect(worker.add(rows, { idempotencyKey: "" })).rejects.toThrow(
      "nonempty",
    );
    await expect(
      worker.add(rows, { idempotencyKey: "worker" }),
    ).resolves.toBeUndefined();
    await worker.add(rows, { idempotencyKey: "worker" });
    expect(await table.version()).toBe(1);
    expect((await table.schema()).fields.map((field) => field.name)).toEqual([
      "id",
    ]);

    const committerDb = await connect(dir.name);
    const committer = await committerDb.openTable("items");
    const result = await (await committer.openWrite(write.id)).commit();
    expect(result.version).toBe(2);
    expect((await committer.query().toArray()).map((row) => row.value)).toEqual(
      ["staged"],
    );

    const discarded = await committer.beginWrite();
    await discarded.add(rows);
    await expect(discarded.abort()).resolves.toBeUndefined();
    await expect(discarded.abort()).resolves.toBeUndefined();
    expect(await committer.version()).toBe(2);
  } finally {
    dir.removeCallback();
  }
});

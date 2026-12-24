// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as tmp from "tmp";
import { type Connection, connect } from "../lancedb";

describe("table features", () => {
  let directory: tmp.DirResult;
  let db: Connection;

  beforeEach(async () => {
    directory = tmp.dirSync({ unsafeCleanup: true });
    db = await connect(directory.name);
  });

  afterEach(() => {
    db.close();
    directory.removeCallback();
  });

  it("creates tables with an edition and features", async () => {
    const options = { edition: "16", features: ["stable_row_ids"] };
    const table = await db.createTable("events", [{ id: 1 }], options);
    const empty = await db.createEmptyTable(
      "empty",
      (await table.schema()),
      options,
    );
    for (const created of [table, empty]) {
      expect(await created.features()).toEqual({
        features: "16 +stable_row_ids",
        fileVersion: "2.2",
        minLanceVersion: "16.0",
      });
    }
  });

  it("updates the features of a table", async () => {
    const table = await db.createTable("events", [{ id: 1 }], {
      edition: "14",
    });
    const updated = await table.updateFeatures({
      edition: "16",
      enable: ["stable_row_ids"],
    });
    expect(updated.features).toBe("16 +stable_row_ids");
    expect(await table.features()).toEqual(updated);
    await expect(
      table.updateFeatures({ disable: ["stable_row_ids"] }),
    ).rejects.toThrow(/stable_row_ids/);
  });
});

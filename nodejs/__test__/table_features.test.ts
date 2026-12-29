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
    const options = { edition: "17", features: ["stable_row_ids"] };
    const table = await db.createTable("events", [{ id: 1 }], options);
    const empty = await db.createEmptyTable(
      "empty",
      await table.schema(),
      options,
    );
    for (const created of [table, empty]) {
      expect(await created.features()).toEqual({
        features: "17 +stable_row_ids",
        fileVersion: "2.2",
        minLanceVersion: "17.0",
      });
    }
  });

  it("updates the features of a table", async () => {
    const table = await db.createTable("events", [{ id: 1 }]);
    expect((await table.features()).features).toBe("no edition");
    const updated = await table.updateFeatures({
      edition: "17",
      enable: ["stable_row_ids"],
    });
    expect(updated.features).toBe("17 +stable_row_ids");
    expect(await table.features()).toEqual(updated);
    await expect(
      table.updateFeatures({ disable: ["stable_row_ids"] }),
    ).rejects.toThrow(/stable_row_ids/);
  });
});

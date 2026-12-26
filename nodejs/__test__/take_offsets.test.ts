// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import * as tmp from "tmp";

import { type Table, connect } from "../lancedb";
import {
  Table as ArrowTable,
  Int32,
  Uint64,
  tableToIPC,
  vectorFromArray,
} from "../lancedb/arrow";

describe("Table.takeOffsets with preserveOrder", () => {
  let directory: tmp.DirResult;
  let table: Table;
  const offsets = [6, 0, 6, 2, 99, 4, 0];
  const idsInRequestOrder = [8, 0, 8, 3, 6, 0];

  beforeEach(async () => {
    directory = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(directory.name);
    table = await db.createTable("rows", [{ id: 0 }, { id: 1 }, { id: 2 }]);
    // Separate writes create fragments. A delete changes the logical offsets
    // without changing the id values used to identify the expected rows.
    await table.add([{ id: 3 }, { id: 4 }, { id: 5 }]);
    await table.add([{ id: 6 }, { id: 7 }, { id: 8 }]);
    await table.delete("id IN (1, 5)");
  });

  afterEach(() => {
    table?.close();
    directory?.removeCallback();
  });

  it.each([1, 3])(
    "restores the input order across fragments, deletions and batches of at most %i rows",
    async (maxBatchLength) => {
      const result = await table
        .takeOffsets(offsets, { preserveOrder: true })
        .select({ sample: "id" })
        .toArrow({ maxBatchLength });
      expect(result.batches.length).toBeGreaterThan(1);
      expect(
        result.batches.every((batch) => batch.numRows <= maxBatchLength),
      ).toBe(true);
      expect(result.schema.fields.map((field) => field.name)).toEqual([
        "sample",
      ]);
      expect(result.getChild("sample")?.toJSON()).toEqual(idsInRequestOrder);
    },
  );

  it("returns explicitly selected logical offsets in request order", async () => {
    const result = await table
      .takeOffsets(offsets, { preserveOrder: true })
      .select(["_rowoffset"])
      .toArrow();
    expect(result.schema.fields.map((field) => field.name)).toEqual([
      "_rowoffset",
    ]);
    expect(result.getChild("_rowoffset")?.toJSON()).toEqual([
      6n,
      0n,
      6n,
      2n,
      4n,
      0n,
    ]);
  });

  it("retains the default result multiset when the option is omitted or false", async () => {
    const expected = [...idsInRequestOrder].sort((a, b) => a - b);
    for (const options of [undefined, { preserveOrder: false }]) {
      const rows = await table.takeOffsets(offsets, options).toArray();
      expect(rows.map((row) => row.id).sort((a, b) => a - b)).toEqual(expected);
    }
  });

  it("keeps the projected schema for missing-only and empty input", async () => {
    for (const offsets of [[], [99, 99]]) {
      const result = await table
        .takeOffsets(offsets, { preserveOrder: true })
        .select(["id"])
        .toArrow();
      expect(result.numRows).toBe(0);
      expect(result.schema.fields.map((field) => field.name)).toEqual(["id"]);
    }
    expect(() => table.takeOffsets([0, -1], { preserveOrder: true })).toThrow(
      /non-negative safe integer/,
    );
  });
});

it("restores ordered offset takes over the Enterprise query protocol", async () => {
  const requests: { columns: string[]; filter: string }[] = [];
  const server = createServer(async (request, response) => {
    response.setHeader("phalanx-version", "0.5.0");
    const path = request.url ?? "";
    if (path.endsWith("/describe/")) {
      response.setHeader("content-type", "application/json");
      response.end(JSON.stringify({ version: 1, schema: { fields: [] } }));
      return;
    }
    if (!path.endsWith("/query/")) {
      response.writeHead(404).end();
      return;
    }
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    requests.push(body);
    // The remote lookup sends a unique offset filter. Return its matching
    // rows in ascending offset order, different from the caller's order.
    const offsets = (String(body.filter).match(/\d+/g) ?? [])
      .map(Number)
      .filter((offset) => offset < 4)
      .sort((a, b) => a - b);
    const answer = new ArrowTable({
      id: vectorFromArray(
        offsets.map((offset) => 100 + offset),
        new Int32(),
      ),
      _rowoffset: vectorFromArray(offsets.map(BigInt), new Uint64()),
    });
    response.setHeader("content-type", "application/vnd.apache.arrow.stream");
    response.end(Buffer.from(tableToIPC(answer, "stream")));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const db = await connect("db://dev", {
      apiKey: "fake",
      hostOverride:
        "http://127.0.0.1:" + (server.address() as AddressInfo).port,
    });
    const table = await db.openTable("rows");
    const result = await table
      .takeOffsets([3, 99, 0, 3, 2], { preserveOrder: true })
      .select(["id"])
      .toArrow();
    expect(result.schema.fields.map((field) => field.name)).toEqual(["id"]);
    expect(result.getChild("id")?.toJSON()).toEqual([103, 100, 103, 102]);
    expect(requests).toHaveLength(1);
    expect(requests[0].columns).toEqual(["id", "_rowoffset"]);
    expect(
      (requests[0].filter.match(/\d+/g) ?? [])
        .map(Number)
        .sort((a, b) => a - b),
    ).toEqual([0, 2, 3, 99]);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

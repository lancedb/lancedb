// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runInNewContext } from "node:vm";
import { Field, Int32, Schema } from "apache-arrow";
import { blob, coerceBlobValue } from "../lancedb/blob";
import { connect } from "../lancedb/index";

const crossRealmBytes = [
  ["ArrayBuffer", "new Uint8Array([1, 2, 3]).buffer", [1, 2, 3]],
  ["Uint8Array", "new Uint8Array([4, 5, 6])", [4, 5, 6]],
  [
    "Uint8Array subarray",
    "new Uint8Array([0, 7, 8, 0]).subarray(1, 3)",
    [7, 8],
  ],
] as const;

it.each(crossRealmBytes)(
  "coerces cross-realm %s in both input shapes",
  (_, source, expected) => {
    const data: unknown = runInNewContext(source);
    for (const input of [data, { data }]) {
      const bytes = coerceBlobValue(input)?.data;
      expect(bytes).toBeInstanceOf(Uint8Array);
      expect(Array.from(bytes!)).toEqual(expected);
    }
  },
);

it("round-trips cross-realm blob bytes through an Embedded table", async () => {
  const directory = await mkdtemp(join(tmpdir(), "lancedb-blob-cross-realm-"));
  try {
    const db = await connect(directory);
    const schema = new Schema([new Field("id", new Int32()), blob("image")]);
    const inputs = crossRealmBytes.flatMap(([, source, expected]) => {
      const data: unknown = runInNewContext(source);
      return [
        { image: data, expected },
        { image: { data }, expected },
      ];
    });
    const table = await db.createTable(
      "blobs",
      inputs.map(({ image }, id) => ({ id, image })),
      { schema },
    );
    const rows = await table.query().select(["id"]).withRowId().toArray();
    const rowIds = new Map(rows.map((row) => [row.id, row._rowid as bigint]));
    const bytes = await table.fetchBlobs(
      "image",
      inputs.map((_, id) => rowIds.get(id)!),
    );
    expect(bytes.map((value) => value && Array.from(value))).toEqual(
      inputs.map(({ expected }) => expected),
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

it.each([
  [
    "new SharedArrayBuffer(4)",
    new SharedArrayBuffer(4),
    "Blob column values must be",
  ],
  ["new Int32Array(1)", new Int32Array(1), "Blob data must be"],
  [
    "new DataView(new ArrayBuffer(4))",
    new DataView(new ArrayBuffer(4)),
    "Blob data must be",
  ],
] as const)(
  "rejects %s from either realm",
  (source, sameRealm, directError) => {
    for (const data of [sameRealm, runInNewContext(source) as unknown]) {
      expect(() => coerceBlobValue(data)).toThrow(directError);
      expect(() => coerceBlobValue({ data })).toThrow(
        "Blob data must be Buffer, Uint8Array, ArrayBuffer, Blob, or null",
      );
    }
  },
);

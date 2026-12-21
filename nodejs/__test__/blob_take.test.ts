// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { getEventListeners } from "node:events";
import { type ServerResponse, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import * as tmp from "tmp";

import { type Table, blob, connect } from "../lancedb";
import {
  Table as ArrowTable,
  Field,
  Int64,
  Schema,
  Struct,
  Uint8,
  Uint32,
  Uint64,
  Utf8,
  tableToIPC,
  vectorFromArray,
} from "../lancedb/arrow";

const INVALID_OFFSETS = [
  1.7,
  -1,
  Number.NaN,
  Number.POSITIVE_INFINITY,
  2 ** 53 + 2,
];

const invalidOffsetMessage = (offset: number) =>
  `Offset at index 1 must be a non-negative safe integer, got ${String(offset)}`;

describe("takeBlobFiles on LanceDB Embedded", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  // Deleting the first row makes every offset differ from its row ID.
  beforeAll(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), false),
      blob("image"),
    ]);
    table = await db.createTable(
      "blobs",
      [
        { id: 0n, image: Buffer.from("deleted") },
        { id: 1n, image: Buffer.from("alpha") },
        { id: 2n, image: null },
      ],
      { schema },
    );
    await table.add([
      { id: 3n, image: Buffer.alloc(0) },
      { id: 4n, image: Buffer.from("delta") },
    ]);
    await table.delete("id = 0");
  });
  afterAll(() => {
    table.close();
    tmpDir.removeCallback();
  });

  it("follows the requested order with independent duplicate handles", async () => {
    const [first, missing, empty, second, duplicate] =
      await table.takeBlobFiles("image", [3, 1, 2, 0, 3]);

    expect(missing).toBeNull();
    expect(empty!.size()).toBe(0n);
    expect(await empty!.read()).toEqual(Buffer.alloc(0));
    expect((await first!.read(2n)).toString()).toBe("de");
    expect(await duplicate!.tell()).toBe(0n);
    expect((await duplicate!.read()).toString()).toBe("delta");
    expect((await first!.read()).toString()).toBe("lta");
    expect((await second!.read()).toString()).toBe("alpha");
    await Promise.all(
      [first, empty, second, duplicate].map((file) => file!.close()),
    );

    expect(await table.takeBlobFiles("image", [])).toEqual([]);
  });

  it("rejects the whole call for an out-of-range offset or a wrong column", async () => {
    await expect(table.takeBlobFiles("image", [0, 4])).rejects.toThrow(
      "row offset 4 is out of range",
    );
    await expect(table.takeBlobFiles("id", [0])).rejects.toThrow(
      "is not a blob column",
    );
    await expect(table.takeBlobFiles("missing", [0])).rejects.toThrow(
      "no column named 'missing'",
    );
  });

  it.each(INVALID_OFFSETS)("rejects invalid offset %p", async (offset) => {
    await expect(table.takeBlobFiles("image", [0, offset])).rejects.toThrow(
      invalidOffsetMessage(offset),
    );
  });

  it("honors an abort signal", async () => {
    const reason = new Error("cancelled by caller");
    await expect(
      table.takeBlobFiles("image", [0], { signal: AbortSignal.abort(reason) }),
    ).rejects.toBe(reason);

    const controller = new AbortController();
    const [file] = await table.takeBlobFiles("image", [0], {
      signal: controller.signal,
    });
    expect(getEventListeners(controller.signal, "abort")).toHaveLength(0);
    await file!.close();
  });
});

const IDENTITY = `v1:${"a".repeat(64)}`;

const descriptorType = new Struct([
  new Field("kind", new Uint8(), false),
  new Field("position", new Uint64(), false),
  new Field("size", new Uint64(), false),
  new Field("blob_id", new Uint32(), false),
  new Field("blob_uri", new Utf8(), false),
]);

// Live rows by offset. Row IDs are offset + 100.
const ROWS = [
  Buffer.from("alpha"),
  null,
  Buffer.alloc(0),
  Buffer.from("delta"),
];

function descriptorStream(offsets: number[]) {
  const fields = [
    new Field(
      "image",
      descriptorType,
      true,
      new Map([["ARROW:extension:name", "lance.blob.v2"]]),
    ),
    new Field("_rowoffset", new Uint64(), false),
    new Field("_rowid", new Uint64(), false),
  ];
  const descriptors = offsets.map((offset) => {
    const value = ROWS[offset];
    return (
      value && {
        // Packed when there are bytes, Inline when empty.
        kind: value.length > 0 ? 1 : 0,
        position: 0n,
        size: BigInt(value.length),
        // biome-ignore lint/style/useNamingConvention: Native Arrow field name.
        blob_id: 0,
        // biome-ignore lint/style/useNamingConvention: Native Arrow field name.
        blob_uri: "",
      }
    );
  });
  return tableToIPC(
    new ArrowTable(new Schema(fields), {
      image: vectorFromArray(descriptors, descriptorType),
      _rowoffset: vectorFromArray(offsets.map(BigInt), new Uint64()),
      _rowid: vectorFromArray(
        offsets.map((offset) => BigInt(offset + 100)),
        new Uint64(),
      ),
    }),
    "stream",
  );
}

type QueryBody = {
  columns: string[];
  filter: string;
  // biome-ignore lint/style/useNamingConvention: Matches the server JSON contract.
  with_row_id: boolean;
};

async function withBlobServer(
  run: (table: Table, paths: string[], queries: QueryBody[]) => Promise<void>,
  stallQuery?: (response: ServerResponse) => void,
) {
  const paths: string[] = [];
  const queries: QueryBody[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      const url = new URL(req.url!, "http://localhost");
      paths.push(url.pathname);
      res.setHeader("phalanx-version", "0.5.0");
      res.setHeader("x-lancedb-version", "7");
      if (url.pathname.endsWith("/describe/")) {
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ version: 7, schema: { fields: [] } }));
        return;
      }
      res.setHeader("x-lancedb-query-snapshot", IDENTITY);
      if (url.pathname.endsWith("/query/")) {
        if (stallQuery) {
          stallQuery(res);
          return;
        }
        const body = JSON.parse(Buffer.concat(chunks).toString()) as QueryBody;
        queries.push(body);
        // Unknown offsets match no row. Reply out of order on purpose.
        const offsets = (body.filter.match(/\d+/g) ?? [])
          .map(Number)
          .filter((offset) => offset < ROWS.length)
          .reverse();
        res.setHeader("content-type", "application/vnd.apache.arrow.stream");
        res.setHeader("x-lancedb-query-version", "7");
        res.end(descriptorStream(offsets));
        return;
      }
      const rowId = Number(url.pathname.split("/").at(-2));
      const value = ROWS[rowId - 100]!;
      const [start, end] = req.headers.range!.slice(6).split("-").map(Number);
      const bytes = value.subarray(start, end + 1);
      res.writeHead(206, {
        "content-range": `bytes ${start}-${start + bytes.length - 1}/${value.length}`,
        "content-length": bytes.length,
      });
      res.end(bytes);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const db = await connect("db://dev", {
      apiKey: "fake",
      hostOverride: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    });
    await run(await db.openTable("test"), paths, queries);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

describe("takeBlobFiles on LanceDB Enterprise", () => {
  it("takes by row offset and keeps order, duplicates, nulls and empties", async () => {
    await withBlobServer(async (table, paths, queries) => {
      const before = paths.length;
      for (const offset of INVALID_OFFSETS) {
        await expect(table.takeBlobFiles("image", [0, offset])).rejects.toThrow(
          invalidOffsetMessage(offset),
        );
      }
      expect(await table.takeBlobFiles("image", [])).toEqual([]);
      expect(paths).toHaveLength(before);

      const [first, missing, empty, second, duplicate] =
        await table.takeBlobFiles("image", [3, 1, 2, 0, 3]);
      expect(queries).toHaveLength(1);
      expect(queries[0].columns).toEqual(["image", "_rowoffset"]);
      expect(queries[0].with_row_id).toBe(true);
      expect(missing).toBeNull();
      expect(empty!.size()).toBe(0n);
      expect((await first!.read(2n)).toString()).toBe("de");
      expect(await duplicate!.tell()).toBe(0n);
      expect((await duplicate!.read()).toString()).toBe("delta");
      expect((await second!.read()).toString()).toBe("alpha");
      await Promise.all(
        [first, empty, second, duplicate].map((file) => file!.close()),
      );

      await expect(table.takeBlobFiles("image", [0, 4])).rejects.toThrow(
        "row offset 4 is out of range",
      );
    });
  });

  it("cancels an in-flight request", async () => {
    let markStalled!: () => void;
    const stalled = new Promise<void>((resolve) => {
      markStalled = resolve;
    });
    let markDisconnected!: () => void;
    const disconnected = new Promise<void>((resolve) => {
      markDisconnected = resolve;
    });
    await withBlobServer(
      async (table) => {
        const controller = new AbortController();
        const rejected = expect(
          table.takeBlobFiles("image", [0], { signal: controller.signal }),
        ).rejects.toMatchObject({ name: "AbortError" });
        await stalled;
        controller.abort();
        await rejected;
        await disconnected;
        expect(getEventListeners(controller.signal, "abort")).toHaveLength(0);
      },
      (response) => {
        response.once("close", markDisconnected);
        markStalled();
      },
    );
  });
});

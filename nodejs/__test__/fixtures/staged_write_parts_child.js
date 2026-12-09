// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

const crypto = require("node:crypto");
const http = require("node:http");
const path = require("node:path");
const swc = require("@swc/core");
const arrow = require("apache-arrow");
// Arrow 19-20 throw "Record batch compression not implemented" inside
// Message.header() for LZ4_FRAME-compressed RecordBatch metadata. Use the
// Arrow 21 test alias only to inspect compressed upload headers, while
// makeBaselineTable continues to use the `apache-arrow` runtime under test.
const arrowIpc = require("apache-arrow-21");

// Load LanceDB TypeScript sources directly so the child always exercises the
// live working tree without depending on a prior `tsc` build.
const swcOptions = {
  jsc: {
    target: "es2022",
    parser: { syntax: "typescript", decorators: true },
    transform: { legacyDecorator: true, decoratorMetadata: true },
  },
  module: { type: "commonjs" },
};
const nodejsRoot = path.resolve(__dirname, "../..");
require.extensions[".ts"] = (mod, filename) => {
  const { code } = swc.transformFileSync(filename, swcOptions);
  mod._compile(code, filename);
};

const { connect } = require(path.join(nodejsRoot, "lancedb/index.ts"));

const DIM = 64;
const NUM_ROWS = 600;
const UPLOAD_ID = "21889f67-0b51-47a4-973e-c051957ac650";

function countRowsInIpcStream(body) {
  const reader = new arrowIpc.MessageReader(body);
  let rows = 0;
  for (;;) {
    const step = reader.next();
    if (step.done) break;
    const message = step.value;
    if (message.headerType === arrowIpc.MessageHeader.RecordBatch) {
      rows += Number(message.header().length);
    }
    // MessageReader.next() reads only metadata; advance past each body without
    // decompressing so the next metadata length is read at the right offset.
    reader.readMessageBody(message.bodyLength);
  }
  return rows;
}

function makeWorkloadRecords(workload) {
  const records = new Array(NUM_ROWS);
  let packedF64Buf;
  if (workload === "packedFloat64") {
    // Nonzero initial byte offset (16) inside one packed ArrayBuffer.
    packedF64Buf = new ArrayBuffer(16 + NUM_ROWS * DIM * 8);
  }
  for (let r = 0; r < NUM_ROWS; r++) {
    let vector;
    if (workload === "mixedNulls" && r % 10 === 0) {
      vector = null;
    } else if (workload === "float32") {
      const arr = new Float32Array(DIM);
      for (let j = 0; j < DIM; j++) arr[j] = ((r * 31 + j * 7) % 1000) * 0.125;
      vector = arr;
    } else if (workload === "packedFloat64") {
      const arr = new Float64Array(packedF64Buf, 16 + r * DIM * 8, DIM);
      for (let j = 0; j < DIM; j++) arr[j] = ((r * 29 + j * 11) % 1000) * 0.25;
      vector = arr;
    } else {
      const arr = new Array(DIM);
      for (let j = 0; j < DIM; j++) arr[j] = ((r * 17 + j * 5) % 1000) * 0.125;
      if (workload === "lateString" && r === NUM_ROWS - 1) {
        arr[DIM - 1] = "0.5";
      }
      vector = arr;
    }
    records[r] = { id: r, text: `row-${r}`, vector };
  }
  return records;
}

function makeBaselineTable(records) {
  const schema = new arrow.Schema([
    new arrow.Field("id", new arrow.Int32(), false),
    new arrow.Field("text", new arrow.Utf8(), true),
    new arrow.Field(
      "vector",
      new arrow.FixedSizeList(
        DIM,
        new arrow.Field("item", new arrow.Float32(), true),
      ),
      true,
    ),
  ]);
  const idCol = arrow.vectorFromArray(
    records.map((r) => r.id),
    schema.fields[0].type,
  );
  const textCol = arrow.vectorFromArray(
    records.map((r) => r.text),
    schema.fields[1].type,
  );
  const vecValues = records.map((r) => r.vector);
  const vecCol = arrow
    .vectorFromArray(
      [...vecValues, new Array(DIM).fill(0.0)],
      schema.fields[2].type,
    )
    .slice(0, records.length);
  return new arrow.Table(schema, { id: idCol, text: textCol, vector: vecCol });
}

function sha256(buf) {
  return crypto.createHash("sha256").update(buf).digest("hex");
}

async function main() {
  let captured = [];
  let unexpectedRequest = null;

  const describeBody = JSON.stringify({
    version: 1,
    schema: {
      fields: [
        { name: "id", type: { type: "int32" }, nullable: false },
        { name: "text", type: { type: "string" }, nullable: true },
        {
          name: "vector",
          type: {
            type: "fixed_size_list",
            fields: [{ name: "item", type: { type: "float" }, nullable: true }],
            length: DIM,
          },
          nullable: true,
        },
      ],
    },
  });

  const server = http.createServer((req, res) => {
    const url = new URL(req.url, "http://127.0.0.1");
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      const body = Buffer.concat(chunks);
      const headers = {
        "Content-Type": "application/json",
        "phalanx-version": "0.4.0",
      };
      if (url.pathname === "/v1/table/items/describe/") {
        res.writeHead(200, headers).end(describeBody);
      } else if (url.pathname === "/v1/table/items/multipart_write/create") {
        res.writeHead(200, headers).end(
          JSON.stringify({
            // biome-ignore lint/style/useNamingConvention: Enterprise REST wire format
            upload_id: UPLOAD_ID,
          }),
        );
      } else if (url.pathname === "/v1/table/items/insert/") {
        captured.push({
          partId: url.searchParams.get("upload_part_id"),
          rows: countRowsInIpcStream(body),
          body,
        });
        res.writeHead(200, headers).end("{}");
      } else if (url.pathname === "/v1/table/items/multipart_write/complete") {
        res.writeHead(200, headers).end(JSON.stringify({ version: 2 }));
      } else if (url.pathname === "/v1/table/items/multipart_write/abort") {
        res.writeHead(200, headers).end("");
      } else {
        unexpectedRequest = `${req.method} ${req.url}`;
        res.writeHead(404, headers).end(JSON.stringify({ error: "not found" }));
      }
    });
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();

  try {
    const db = await connect("db://dev", {
      apiKey: "fake",
      hostOverride: `http://127.0.0.1:${port}`,
    });
    const table = await db.openTable("items");

    const workloads = [
      "dense",
      "float32",
      "packedFloat64",
      "mixedNulls",
      "lateString",
    ];
    const results = {};

    for (const workload of workloads) {
      const records = makeWorkloadRecords(workload);
      const baselineTable = makeBaselineTable(records);
      const idempotencyKey = `k-${workload}`;

      const write = await table.beginWrite();

      captured = [];
      await write.add(baselineTable, { idempotencyKey });
      const baselineParts = captured;

      const worker = await table.openWrite(write.id);
      captured = [];
      await worker.add(records, { idempotencyKey });
      const sdkParts = captured;

      await write.abort();

      const bodiesEqual =
        baselineParts.length === sdkParts.length &&
        baselineParts.every((p, i) => p.body.equals(sdkParts[i].body));

      results[workload] = {
        baselinePartIds: baselineParts.map((p) => p.partId),
        sdkPartIds: sdkParts.map((p) => p.partId),
        baselinePartRows: baselineParts.map((p) => p.rows),
        sdkPartRows: sdkParts.map((p) => p.rows),
        baselineBodyHashes: baselineParts.map((p) => sha256(p.body)),
        sdkBodyHashes: sdkParts.map((p) => sha256(p.body)),
        bodiesEqual,
      };
    }

    table.close();
    db.close();
    process.stdout.write(
      JSON.stringify({
        numRows: NUM_ROWS,
        unexpectedRequest,
        results,
      }),
    );
  } finally {
    await new Promise((resolve) => {
      server.closeAllConnections();
      server.close(() => resolve());
    });
  }
}

main().catch((err) => {
  process.stderr.write(`${err?.stack ?? err}\n`);
  process.exit(1);
});

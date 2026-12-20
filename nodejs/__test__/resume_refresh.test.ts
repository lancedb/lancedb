// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { once } from "node:events";
import { createServer } from "node:http";
import { type Connection, connect } from "../lancedb";

describe("resumeRefresh", () => {
  let db: Connection;
  const requests: unknown[] = [];
  const server = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    const body = JSON.parse(data || "{}");
    if (req.url === "/v1/table/test/describe/") {
      res.end('{"version":1,"schema":{"fields":[]}}');
      return;
    }
    if (req.url === "/v1/table/test/branches/list/") {
      res.end(
        '{"branches":{"exp":{"parentVersion":1,"createAt":1,"manifestSize":1}}}',
      );
      return;
    }
    requests.push([req.method, req.url, body]);
    if (req.url === "/v1/table/test/resume_refresh") {
      if (body.job_id === "unsafe") {
        res
          .writeHead(400)
          .end("Check the external result before issuing another refresh");
      } else if (body.job_id === "unsupported") {
        res.writeHead(404).end("Unknown endpoint");
      } else {
        res.end('{"job_id":"successor"}');
      }
    } else if (req.url === "/v1/jobs/wait") {
      res.writeHead(404).end();
    } else if (req.url === "/v1/jobs/describe") {
      res.end(`{
        "job_id":"successor","job_type":"function_refresh","job_state":"DONE",
        "result":{"rows_assigned":12,"rows_failed":0,"rows_remaining":0,
                  "source_version":7,"published_version":8}
      }`);
    } else {
      res.writeHead(400).end("Unexpected request");
    }
  });

  beforeAll(async () => {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string")
      throw new Error("Expected TCP");
    db = await connect("db://dev", {
      apiKey: "fake",
      hostOverride: `http://127.0.0.1:${address.port}`,
    });
  });

  afterAll(async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  beforeEach(() => {
    requests.length = 0;
  });

  it("waits for the typed successor when the wait endpoint is unavailable", async () => {
    const table = await db.openTable("test");
    const job = await table.resumeRefresh("failed");
    expect(job.id).toBe("successor");
    expect(await job.wait()).toEqual({
      rowsAssigned: 12n,
      rowsFailed: 0n,
      rowsRemaining: 0n,
      sourceVersion: 7n,
      publishedVersion: 8n,
      errorGroups: [],
      errorGroupsTruncated: false,
    });
    expect(requests).toEqual([
      ["POST", "/v1/table/test/resume_refresh", { ["job_id"]: "failed" }],
      [
        "POST",
        "/v1/jobs/wait",
        expect.objectContaining({ ["job_id"]: "successor" }),
      ],
      [
        "POST",
        "/v1/jobs/describe",
        expect.objectContaining({ ["job_id"]: "successor" }),
      ],
    ]);
  });

  it.each([
    ["unsafe", 400, "Check the external result"],
    ["unsupported", 404, "Unknown endpoint"],
  ] as const)(
    "propagates %s recovery errors on the current branch",
    async (jobId, statusCode, message) => {
      const table = await db.openTable("test", undefined, { branch: "exp" });
      await expect(table.resumeRefresh(jobId)).rejects.toMatchObject({
        statusCode,
        message: expect.stringContaining(message),
      });
      expect(requests).toEqual([
        [
          "POST",
          "/v1/table/test/resume_refresh",
          { ["job_id"]: jobId, branch: "exp" },
        ],
      ]);
    },
  );

  it("requires Enterprise", async () => {
    const embedded = await connect("memory://");
    const table = await embedded.createTable("test", [{ id: 1 }]);
    await expect(table.resumeRefresh("failed")).rejects.toThrow(
      "resuming a Function refresh requires LanceDB Enterprise",
    );
  });
});

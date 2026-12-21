// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  type IncomingMessage,
  type Server,
  type ServerResponse,
  createServer,
} from "node:http";
import { join } from "node:path";
import * as tmp from "tmp";
import { type Table, connect } from "../lancedb";
import { tableFromIPC } from "../lancedb/arrow";

export type EventRow = {
  id: number;
  kind: string;
  label: string;
};

interface RecordedRequest {
  route: string;
  query: URLSearchParams;
  contentType: string | undefined;
  body: Buffer;
  json?: Record<string, unknown>;
  rows?: EventRow[];
}

interface FixtureOptions {
  rejectInsert?: boolean;
}

interface PushdownFixture {
  uri: string;
  branchName: string;
  initialVersion: number;
  requests: RecordedRequest[];
  errors: unknown[];
  openDirectBranch: () => Promise<Table>;
  openDirectMain: () => Promise<Table>;
  mutations: () => RecordedRequest[];
  close: () => Promise<void>;
}

export const INITIAL_ROWS: EventRow[] = [
  { id: 1, kind: "a", label: "old" },
  { id: 1, kind: "b", label: "keep" },
];

const EXPECTED_ID = ["analytics", "events"];
const EXPECTED_ENCODED_ID = "analytics$events";

export function sortRows(rows: EventRow[]): EventRow[] {
  return [...rows].sort(
    (left, right) => left.id - right.id || left.kind.localeCompare(right.kind),
  );
}

export async function readRows(table: Table): Promise<EventRow[]> {
  const rows = await table.query().toArray();
  return sortRows(
    rows.map((row) => ({
      id: Number(row.id),
      kind: String(row.kind),
      label: String(row.label),
    })),
  );
}

function decodeArrowRows(body: Buffer): EventRow[] {
  const arrowTable = tableFromIPC(body);
  return arrowTable.toArray().map((row) => ({
    id: Number(row.id),
    kind: String(row.kind),
    label: String(row.label),
  }));
}

async function readBody(req: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }
  return Buffer.concat(chunks);
}

function sendJson(
  res: ServerResponse,
  statusCode: number,
  payload: Record<string, unknown>,
): void {
  res.statusCode = statusCode;
  res.setHeader("content-type", "application/json");
  res.end(JSON.stringify(payload));
}

function assertObjectId(value: unknown, route: string): void {
  if (
    !Array.isArray(value) ||
    value.length !== EXPECTED_ID.length ||
    value.some((part, index) => part !== EXPECTED_ID[index])
  ) {
    throw new Error(`Unexpected object id for ${route}`);
  }
}

export async function createFixture(
  options: FixtureOptions = {},
): Promise<PushdownFixture> {
  const tmpDir = tmp.dirSync({ unsafeCleanup: true });
  const branchName = "feature";
  const tableLocation = join(tmpDir.name, "events.lance");
  const directDb = await connect(tmpDir.name);
  const requests: RecordedRequest[] = [];
  const errors: unknown[] = [];

  const mainTable = await directDb.createTable(
    "events",
    INITIAL_ROWS.map((row) => ({ ...row })),
  );
  const branchTable = await (await mainTable.branches()).create(branchName);
  const initialVersion = await branchTable.version();

  const openDirectBranch = () =>
    directDb.openTable("events", [], { branch: branchName });
  const openDirectMain = () => directDb.openTable("events");

  let port = 0;

  const handleRequest = async (
    req: IncomingMessage,
    res: ServerResponse,
  ): Promise<void> => {
    const method = req.method ?? "";
    const parsedUrl = new URL(req.url ?? "/", `http://127.0.0.1:${port}`);
    const match = /^\/v1\/table\/([^/]+)\/([^/]+)$/.exec(parsedUrl.pathname);
    if (method !== "POST" || match === null) {
      throw new Error(`Unexpected request: ${method} ${parsedUrl.pathname}`);
    }

    const decodedId = decodeURIComponent(match[1]);
    const route = match[2];
    if (decodedId !== EXPECTED_ENCODED_ID) {
      throw new Error(`Unexpected table id segment: ${decodedId}`);
    }
    if (parsedUrl.searchParams.get("delimiter") !== "$") {
      throw new Error(`Unexpected delimiter on ${route}`);
    }

    const body = await readBody(req);
    const contentType = req.headers["content-type"];
    const record: RecordedRequest = {
      route,
      query: parsedUrl.searchParams,
      contentType,
      body,
    };

    if (route === "describe") {
      const json = JSON.parse(body.toString("utf8")) as Record<string, unknown>;
      assertObjectId(json.id, route);
      record.json = json;
      requests.push(record);
      sendJson(res, 200, {
        location: tableLocation,
        ["managed_versioning"]: false,
      });
      return;
    }

    // Count every attempted mutation before decoding or executing it.
    requests.push(record);

    if (route === "insert") {
      if (options.rejectInsert) {
        sendJson(res, 400, { code: 13, error: "insert rejected by fixture" });
        return;
      }
      if (!contentType?.startsWith("application/vnd.apache.arrow.stream")) {
        throw new Error(`Unexpected insert content-type: ${contentType}`);
      }
      const mode = parsedUrl.searchParams.get("mode");
      if (mode !== "append" && mode !== "overwrite") {
        throw new Error(`Unexpected insert mode: ${mode}`);
      }
      const targetBranch = parsedUrl.searchParams.get("branch");
      const rows = decodeArrowRows(body);
      record.rows = rows;
      const writer =
        targetBranch === null
          ? await openDirectMain()
          : await directDb.openTable("events", [], { branch: targetBranch });
      const result = await writer.add(rows, { mode });
      sendJson(res, 200, { version: result.version });
      return;
    }

    if (route === "merge_insert") {
      if (!contentType?.startsWith("application/vnd.apache.arrow.stream")) {
        throw new Error(`Unexpected merge_insert content-type: ${contentType}`);
      }
      const onColumns = parsedUrl.searchParams.getAll("on");
      const targetBranch = parsedUrl.searchParams.get("branch");
      const rows = decodeArrowRows(body);
      record.rows = rows;
      const writer =
        targetBranch === null
          ? await openDirectMain()
          : await directDb.openTable("events", [], { branch: targetBranch });
      let builder = writer.mergeInsert(onColumns);
      if (parsedUrl.searchParams.get("when_matched_update_all") === "true") {
        const filter = parsedUrl.searchParams.get(
          "when_matched_update_all_filt",
        );
        builder = builder.whenMatchedUpdateAll(
          filter === null ? undefined : { where: filter },
        );
      }
      if (
        parsedUrl.searchParams.get("when_not_matched_insert_all") === "true"
      ) {
        builder = builder.whenNotMatchedInsertAll();
      }
      if (
        parsedUrl.searchParams.get("when_not_matched_by_source_delete") ===
        "true"
      ) {
        const filter = parsedUrl.searchParams.get(
          "when_not_matched_by_source_delete_filt",
        );
        builder = builder.whenNotMatchedBySourceDelete(
          filter === null ? undefined : { where: filter },
        );
      }
      const useIndexParam = parsedUrl.searchParams.get("use_index");
      if (useIndexParam !== null) {
        builder = builder.useIndex(useIndexParam === "true");
      }
      const result = await builder.execute(rows);
      sendJson(res, 200, {
        version: result.version,
        ["num_inserted_rows"]: result.numInsertedRows,
        ["num_updated_rows"]: result.numUpdatedRows,
        ["num_deleted_rows"]: result.numDeletedRows,
      });
      return;
    }

    if (route === "update") {
      const json = JSON.parse(body.toString("utf8")) as Record<string, unknown>;
      assertObjectId(json.id, route);
      record.json = json;
      const targetBranch =
        typeof json.branch === "string" ? json.branch : undefined;
      const predicate =
        typeof json.predicate === "string" ? json.predicate : undefined;
      const pairs = json.updates as string[][];
      const valuesSql: Record<string, string> = {};
      for (const [column, expr] of pairs) {
        valuesSql[column] = expr;
      }
      const writer = await directDb.openTable(
        "events",
        [],
        targetBranch === undefined ? undefined : { branch: targetBranch },
      );
      const result = await writer.update({ valuesSql, where: predicate });
      sendJson(res, 200, {
        version: result.version,
        ["updated_rows"]: result.rowsUpdated,
      });
      return;
    }

    if (route === "delete") {
      const json = JSON.parse(body.toString("utf8")) as Record<string, unknown>;
      assertObjectId(json.id, route);
      record.json = json;
      const targetBranch =
        typeof json.branch === "string" ? json.branch : undefined;
      const predicate = String(json.predicate);
      const writer = await directDb.openTable(
        "events",
        [],
        targetBranch === undefined ? undefined : { branch: targetBranch },
      );
      const result = await writer.delete(predicate);
      sendJson(res, 200, { version: result.version });
      return;
    }

    if (route === "create_index") {
      const json = JSON.parse(body.toString("utf8")) as Record<string, unknown>;
      assertObjectId(json.id, route);
      record.json = json;
      const targetBranch =
        typeof json.branch === "string" ? json.branch : undefined;
      const column = String(json.column);
      const name = typeof json.name === "string" ? json.name : undefined;
      const writer = await directDb.openTable(
        "events",
        [],
        targetBranch === undefined ? undefined : { branch: targetBranch },
      );
      await writer.createIndex(column, { name });
      sendJson(res, 200, {});
      return;
    }

    throw new Error(`Unexpected mutation route: ${route}`);
  };

  const server: Server = createServer((req, res) => {
    handleRequest(req, res).catch((err: unknown) => {
      errors.push(err);
      if (!res.headersSent) {
        const message = err instanceof Error ? err.message : String(err);
        sendJson(res, 500, { error: message });
      } else {
        res.end();
      }
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.off("error", reject);
      resolve();
    });
  });

  const address = server.address();
  if (typeof address !== "object" || address === null) {
    throw new Error("Expected TCP server address");
  }
  port = address.port;
  const uri = `http://127.0.0.1:${port}`;

  const close = async (): Promise<void> => {
    try {
      directDb.close();
    } finally {
      try {
        await new Promise<void>((resolve, reject) => {
          server.close((err) => {
            if (err) {
              reject(err);
            } else {
              resolve();
            }
          });
          server.closeAllConnections?.();
        });
      } finally {
        tmpDir.removeCallback();
      }
    }
  };

  return {
    uri,
    branchName,
    initialVersion,
    requests,
    errors,
    openDirectBranch,
    openDirectMain,
    mutations: () => requests.filter((req) => req.route !== "describe"),
    close,
  };
}

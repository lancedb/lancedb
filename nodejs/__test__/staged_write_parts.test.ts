// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { spawnSync } from "node:child_process";
import * as path from "node:path";

type WorkloadReport = {
  baselinePartIds: (string | null)[];
  sdkPartIds: (string | null)[];
  baselinePartRows: number[];
  sdkPartRows: number[];
  baselineBodyHashes: string[];
  sdkBodyHashes: string[];
  bodiesEqual: boolean;
};

type ChildReport = {
  numRows: number;
  unexpectedRequest: string | null;
  results: Record<string, WorkloadReport>;
};

describe("Enterprise staged-write part identity", () => {
  it("produces identical ordered part IDs, row counts, and bodies across all workloads", () => {
    const child = path.join(__dirname, "fixtures/staged_write_parts_child.js");
    const result = spawnSync(process.execPath, [child], {
      env: {
        ...process.env,
        // biome-ignore lint/style/useNamingConvention: Rust Enterprise client env var
        LANCE_CLIENT_MAX_BYTES_PER_REQUEST: "4096",
      },
      timeout: 60_000,
      encoding: "utf8",
    });

    if (result.status !== 0 || result.signal !== null) {
      throw new Error(
        `Child failed (status=${result.status}, signal=${result.signal}):\n${result.stderr}`,
      );
    }

    expect(result.signal).toBeNull();
    expect(result.status).toBe(0);

    const report = JSON.parse(result.stdout) as ChildReport;
    expect(report.unexpectedRequest).toBeNull();

    const workloads = [
      "dense",
      "float32",
      "packedFloat64",
      "mixedNulls",
      "lateString",
    ];
    for (const workload of workloads) {
      const entry = report.results[workload];
      expect(entry).toBeDefined();

      // Must span multiple parts and cover every input row so trailing-part
      // mismatch risks are genuinely exercised.
      expect(entry.baselinePartIds.length).toBeGreaterThan(1);
      const baselineTotalRows = entry.baselinePartRows.reduce(
        (sum, n) => sum + n,
        0,
      );
      expect(baselineTotalRows).toBe(report.numRows);

      // Exact part count, order, IDs, row counts, and bodies.
      expect(entry.sdkPartIds).toEqual(entry.baselinePartIds);
      expect(entry.sdkPartRows).toEqual(entry.baselinePartRows);
      expect(entry.sdkBodyHashes).toEqual(entry.baselineBodyHashes);
      expect(entry.bodiesEqual).toBe(true);
    }
  }, 60_000);
});

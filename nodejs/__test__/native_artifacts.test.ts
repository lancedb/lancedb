// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const script = join(__dirname, "..", "scripts", "check-native-artifacts.js");
const x64Addon = join("npm", "linux-x64-gnu", "lancedb.linux-x64-gnu.node");
const arm64Addon = join(
  "npm",
  "linux-arm64-musl",
  "lancedb.linux-arm64-musl.node",
);
let packageDir: string;

function createArtifact(relativePath: string, content = "fixture") {
  const path = join(packageDir, relativePath);
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
}

function runArtifactCheck() {
  return spawnSync(process.execPath, [script], {
    cwd: packageDir,
    encoding: "utf8",
  });
}

beforeEach(() => {
  packageDir = mkdtempSync(join(tmpdir(), "lancedb-native-artifacts-"));
  createArtifact(
    "package.json",
    JSON.stringify({
      name: "@lancedb/lancedb",
      version: "0.0.0",
      napi: {
        binaryName: "lancedb",
        targets: ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-musl"],
      },
    }),
  );
  createArtifact(x64Addon);
});

afterEach(() => {
  rmSync(packageDir, { recursive: true, force: true });
});

test("rejects a missing addon and names its expected path", () => {
  expect(runArtifactCheck()).toMatchObject({
    status: 1,
    stderr: expect.stringContaining(arm64Addon),
  });
});

test("rejects an addon with the wrong filename in its package directory", () => {
  createArtifact(join(dirname(arm64Addon), "wrong.linux-arm64-musl.node"));

  expect(runArtifactCheck()).toMatchObject({
    status: 1,
    stderr: expect.stringContaining(arm64Addon),
  });
});

test("rejects an empty addon", () => {
  createArtifact(arm64Addon, "");

  expect(runArtifactCheck()).toMatchObject({
    status: 1,
    stderr: expect.stringContaining(arm64Addon),
  });
});

test("accepts a complete set of addons", () => {
  createArtifact(arm64Addon);

  expect(runArtifactCheck()).toMatchObject({ status: 0, stderr: "" });
});

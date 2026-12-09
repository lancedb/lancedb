// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

const { statSync } = require("node:fs");
const path = require("node:path");
const { readNapiConfig } = require("@napi-rs/cli");

async function checkNativeArtifacts(packageDir) {
  const { binaryName, targets } = await readNapiConfig(
    path.join(packageDir, "package.json"),
  );
  const missing = [];

  for (const { platformArchABI } of targets) {
    const binary = path.join(
      "npm",
      platformArchABI,
      `${binaryName}.${platformArchABI}.node`,
    );
    const stats = statSync(path.join(packageDir, binary), {
      throwIfNoEntry: false,
    });
    if (!stats?.isFile() || stats.size === 0) {
      missing.push(binary);
    }
  }

  if (missing.length > 0) {
    throw new Error(
      `Missing or empty native artifacts:\n${missing.join("\n")}\nAssemble all native artifacts before publishing.`,
    );
  }
}

checkNativeArtifacts(process.cwd()).catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});

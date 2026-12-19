// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { existsSync } from "node:fs";
import { join } from "node:path";
import packageJson = require("../package.json");

describe("package metadata", () => {
  it.each(["openai", "@huggingface/transformers"])(
    "keeps the embedding provider %s opt-in for consumers",
    (provider) => {
      expect(packageJson.peerDependencies).toHaveProperty(provider);
      expect(packageJson.peerDependenciesMeta).toHaveProperty(provider, {
        optional: true,
      });
      expect(packageJson.dependencies).not.toHaveProperty(provider);
      expect(packageJson).not.toHaveProperty([
        "optionalDependencies",
        provider,
      ]);
    },
  );

  it("requires Node.js type declarations compatible with the runtime", () => {
    expect(packageJson.engines.node).toBe(">= 22");
    expect(packageJson.peerDependencies["@types/node"]).toBe(">=22");
    expect(packageJson.peerDependenciesMeta["@types/node"]).toEqual({
      optional: true,
    });
  });

  it("whitelists files to include in the npm package", () => {
    expect(packageJson.files).toEqual([
      "dist",
      "!dist/**/*.node",
      "NODEJS_THIRD_PARTY_LICENSES.md",
      "RUST_THIRD_PARTY_LICENSES.html",
      "README.md",
    ]);

    const packageRoot = join(__dirname, "..");
    for (const entry of packageJson.files) {
      if (entry.startsWith("!") || entry === "dist") {
        continue;
      }
      expect(existsSync(join(packageRoot, entry))).toBe(true);
    }
    expect(existsSync(join(packageRoot, ".npmignore"))).toBe(false);
  });
});

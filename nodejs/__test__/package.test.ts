// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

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
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

// Child for the leading-null guard: loads lancedb/schema.ts from source via
// @swc/core with the native addon stubbed.
const Module = require("node:module");
const path = require("node:path");

const [, , nodejsDir, rowsArg] = process.argv;
const swc = require(require.resolve("@swc/core", { paths: [nodejsDir] }));
require.extensions[".ts"] = (m, filename) => {
  const { code } = swc.transformFileSync(filename, {
    jsc: {
      target: "es2022",
      parser: { syntax: "typescript", decorators: true },
      transform: { legacyDecorator: true, decoratorMetadata: true },
    },
    module: { type: "commonjs" },
  });
  m._compile(code, filename);
};

const lancedbDir = path.join(nodejsDir, "lancedb");
const nativeStub = path.join(lancedbDir, "native.js");
const origResolve = Module._resolveFilename;
Module._resolveFilename = function (request, parent, ...rest) {
  if (
    parent?.filename?.startsWith(`${lancedbDir}${path.sep}`) &&
    (request === "./native" || request === "./native.js")
  ) {
    return nativeStub;
  }
  return origResolve.call(this, request, parent, ...rest);
};
require.cache[nativeStub] = {
  id: nativeStub,
  filename: nativeStub,
  loaded: true,
  exports: {
    // biome-ignore lint/style/useNamingConvention: matches native addon export name
    BlobFile: class {},
  },
};

const { inferSchema } = require(path.join(lancedbDir, "schema.ts"));
const rows = Array.from({ length: Number(rowsArg) }, () => ({ v: null }));
rows.push({ v: 1.5 });
const start = process.hrtime.bigint();
const schema = inferSchema(rows, undefined, {
  dictionaryEncodeStrings: false,
  vectorColumns: {},
});
const ms = Number(process.hrtime.bigint() - start) / 1e6;
process.stdout.write(
  JSON.stringify({ ms, type: String(schema.fields[0].type) }),
);

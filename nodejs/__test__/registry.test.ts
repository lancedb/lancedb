// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as apiArrow from "apache-arrow";

import * as tmp from "tmp";

import { arrowVersions } from "./arrow_versions";

import { connect } from "../lancedb";
import {
  EmbeddingFunction,
  EmbeddingFunctionRegistry,
  FunctionOptions,
  LanceSchema,
  UntrustedEmbeddingConfigError,
  UntrustedEmbeddingFunction,
} from "../lancedb/embedding";
import { getRegistry as getRegistryWithBuiltIns } from "../lancedb/embedding";
import { getRegistry, register } from "../lancedb/embedding/registry";
import { TransformersEmbeddingFunction } from "../lancedb/embedding/transformers";

describe.each(arrowVersions)("LanceSchema", (arrow) => {
  test("should preserve input order", async () => {
    const schema = LanceSchema({
      id: new arrow.Int32(),
      text: new arrow.Utf8(),
      vector: new arrow.Float32(),
    });
    expect(schema.fields.map((x) => x.name)).toEqual(["id", "text", "vector"]);
  });
});

describe.each(arrowVersions)("Registry", (arrow) => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
    getRegistry().reset();
  });

  it("should register a new item to the registry", async () => {
    @register("mock-embedding")
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      constructor() {
        super();
      }
      ndims() {
        return 3;
      }
      embeddingDataType() {
        return new arrow.Float32() as apiArrow.Float;
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }

    const func = getRegistry()
      .get<MockEmbeddingFunction>("mock-embedding")!
      .create();

    const schema = LanceSchema({
      id: new arrow.Int32(),
      text: func.sourceField(new arrow.Utf8() as apiArrow.DataType),
      vector: func.vectorField(),
    });

    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "test",
      [
        { id: 1, text: "hello" },
        { id: 2, text: "world" },
      ],
      { schema },
    );
    const expected = [
      [1, 2, 3],
      [1, 2, 3],
    ];
    const actual = await table.query().toArrow();
    const vectors = actual.getChild("vector")!.toArray();
    expect(JSON.parse(JSON.stringify(vectors))).toEqual(
      JSON.parse(JSON.stringify(expected)),
    );
  });
  test("should error if registering with the same name", async () => {
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      constructor() {
        super();
      }
      ndims() {
        return 3;
      }
      embeddingDataType() {
        return new arrow.Float32() as apiArrow.Float;
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }
    register("mock-embedding")(MockEmbeddingFunction);
    expect(() => register("mock-embedding")(MockEmbeddingFunction)).toThrow(
      'Embedding function with alias "mock-embedding" already exists',
    );
  });
  test("parseFunctions keeps entries sharing a function name", async () => {
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      ndims() {
        return 3;
      }
      embeddingDataType() {
        return new arrow.Float32() as apiArrow.Float;
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }
    register("mock-embedding")(MockEmbeddingFunction);
    const parsed = await getRegistry().parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "mock-embedding",
              sourceColumn: "text",
              vectorColumn: "vector_a",
              model: {},
            },
            {
              name: "mock-embedding",
              sourceColumn: "text",
              vectorColumn: "vector_b",
              model: {},
            },
          ]),
        ],
      ]),
    );
    expect([...parsed.values()].map((f) => f.vectorColumn)).toEqual([
      "vector_a",
      "vector_b",
    ]);

    // The Python bindings write snake_case keys.
    const snake = await getRegistry().parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name: "mock-embedding",
              // biome-ignore lint/style/useNamingConvention: the Python wire spelling
              source_column: "text",
              // biome-ignore lint/style/useNamingConvention: the Python wire spelling
              vector_column: "vector_a",
              model: {},
            },
            {
              name: "mock-embedding",
              // biome-ignore lint/style/useNamingConvention: the Python wire spelling
              source_column: "text",
              // biome-ignore lint/style/useNamingConvention: the Python wire spelling
              vector_column: "vector_b",
              model: {},
            },
          ]),
        ],
      ]),
    );
    expect([...snake.keys()]).toEqual(["vector_a", "vector_b"]);
    expect([...snake.values()].map((f) => f.sourceColumn)).toEqual([
      "text",
      "text",
    ]);
  });
  test("schema should contain correct metadata", async () => {
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      constructor(args: FunctionOptions = {}) {
        super();
        this.resolveVariables(args);
      }
      ndims() {
        return 3;
      }
      embeddingDataType() {
        return new arrow.Float32() as apiArrow.Float;
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
    }
    const func = new MockEmbeddingFunction({ someText: "hello" });

    const schema = LanceSchema({
      id: new arrow.Int32(),
      text: func.sourceField(new arrow.Utf8() as apiArrow.DataType),
      vector: func.vectorField(),
    });
    const expectedMetadata = new Map<string, string>([
      [
        "embedding_functions",
        JSON.stringify([
          {
            sourceColumn: "text",
            vectorColumn: "vector",
            name: "MockEmbeddingFunction",
            model: { someText: "hello" },
          },
        ]),
      ],
    ]);
    expect(schema.metadata).toEqual(expectedMetadata);
  });
});

describe("Registry.setVar", () => {
  const registry = getRegistry();

  beforeEach(() => {
    @register("mock-embedding")
    // biome-ignore lint/correctness/noUnusedVariables :
    class MockEmbeddingFunction extends EmbeddingFunction<string> {
      constructor(optionsRaw: FunctionOptions = {}) {
        super();
        const options = this.resolveVariables(optionsRaw);

        expect(optionsRaw["someKey"].startsWith("$var:someName")).toBe(true);
        expect(options["someKey"]).toBe("someValue");

        if (options["secretKey"]) {
          expect(optionsRaw["secretKey"]).toBe("$var:secretKey");
          expect(options["secretKey"]).toBe("mySecret");
        }
      }
      async computeSourceEmbeddings(data: string[]) {
        return data.map(() => [1, 2, 3]);
      }
      embeddingDataType() {
        return new apiArrow.Float32();
      }
      protected getSensitiveKeys() {
        return ["secretKey"];
      }
    }
  });
  afterEach(() => {
    registry.reset();
  });

  it("Should error if the variable is not set", () => {
    console.log(registry.get("mock-embedding"));
    expect(() =>
      registry.get("mock-embedding")!.create({ someKey: "$var:someName" }),
    ).toThrow('Variable "someName" not found');
  });

  it("should use default values if not set", () => {
    registry
      .get("mock-embedding")!
      .create({ someKey: "$var:someName:someValue" });
  });

  it("should set a variable that the embedding function understand", () => {
    registry.setVar("someName", "someValue", { secret: false });
    registry.get("mock-embedding")!.create({ someKey: "$var:someName" });
  });

  it("should reject secrets that aren't passed as variables", () => {
    registry.setVar("someName", "someValue", { secret: false });
    expect(() =>
      registry
        .get("mock-embedding")!
        .create({ secretKey: "someValue", someKey: "$var:someName" }),
    ).toThrow(
      'The key "secretKey" is sensitive and cannot be set directly. Please use the $var: syntax to set it.',
    );
  });

  it("should not serialize secrets", () => {
    registry.setVar("someName", "someValue", { secret: false });
    registry.setVar("secretKey", "mySecret");
    const func = registry
      .get("mock-embedding")!
      .create({ secretKey: "$var:secretKey", someKey: "$var:someName" });
    expect(func.toJSON()).toEqual({
      secretKey: "$var:secretKey",
      someKey: "$var:someName",
    });
  });
});

describe("Restoring embedding functions from table metadata", () => {
  const registry = getRegistry();
  const secret = "sk-very-secret";
  let constructed: FunctionOptions[];

  class MockEmbeddingFunction extends EmbeddingFunction<string> {
    options: FunctionOptions;
    constructor(optionsRaw: FunctionOptions = {}) {
      super();
      this.options = this.resolveVariables(optionsRaw);
      constructed.push(this.options);
      if (this.options.model === "unknown") {
        throw new Error(`Unknown model: ${this.options.model}`);
      }
    }
    static loadedModels(options: FunctionOptions): [string, undefined][] {
      return options.model && options.model !== "default"
        ? [[options.model, undefined]]
        : [];
    }
    static endpoints(options: FunctionOptions): string[] {
      return options.baseUrl ? [options.baseUrl] : [];
    }
    ndims() {
      return 3;
    }
    embeddingDataType() {
      return new apiArrow.Float32();
    }
    async computeSourceEmbeddings(data: string[]) {
      return data.map(() => [1, 2, 3]);
    }
    protected getSensitiveKeys() {
      return ["apiKey"];
    }
  }

  let nameCounter = 0;
  function registerMock(
    options: { safeToRestore?: boolean } = { safeToRestore: true },
    ctor: typeof MockEmbeddingFunction = MockEmbeddingFunction,
  ): string {
    const name = `restore-mock-${nameCounter++}`;
    registry.register(name, options)(ctor);
    return name;
  }

  async function restore(
    name: string,
    model: FunctionOptions,
    restoring: EmbeddingFunctionRegistry = registry,
  ): Promise<EmbeddingFunction> {
    const parsed = await restoring.parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            { name, sourceColumn: "text", vectorColumn: "vector", model },
          ]),
        ],
      ]),
    );
    return parsed.get("vector")!.function;
  }

  async function restoreError(name: string, model: FunctionOptions) {
    try {
      const func = await restore(name, model);
      await func.computeQueryEmbeddings("hello");
    } catch (e) {
      return e as Error;
    }
    throw new Error("expected restoring to fail");
  }

  beforeEach(() => {
    constructed = [];
  });
  afterEach(() => {
    registry.reset();
  });

  it("reset clears public and secret variables", () => {
    const fresh = new EmbeddingFunctionRegistry();
    fresh.setVar("model", "custom", { secret: false });
    fresh.setVar("apiKey", secret, { secret: true });

    fresh.reset();

    expect(fresh.getVar("apiKey")).toBeUndefined();
    expect(fresh.getVar("model")).toBeUndefined();
  });

  it("reset revokes function and configuration trust after registration", async () => {
    const fresh = new EmbeddingFunctionRegistry();
    const name = "reset-mock";
    fresh.register(name)(MockEmbeddingFunction);
    fresh.allowFunction(name);
    const { model } = fresh.functionToMetadata({
      sourceColumn: "text",
      function: fresh.get(name)!.create({ other: 1 }),
    });

    fresh.reset();
    fresh.register(name)(MockEmbeddingFunction);

    expect(await restore(name, model, fresh)).toBeInstanceOf(
      UntrustedEmbeddingFunction,
    );
  });

  it("reset revokes model and endpoint approvals for safe functions", async () => {
    const fresh = new EmbeddingFunctionRegistry();
    const name = "reset-mock";
    const baseUrl = "https://approved.example";
    fresh.register(name)(MockEmbeddingFunction);
    fresh.allowModel("approved");
    fresh.allowEndpoint(baseUrl);
    fresh.functionToMetadata({
      sourceColumn: "text",
      function: fresh.get(name)!.create({ model: "created" }),
    });

    fresh.reset();
    fresh.register(name, { safeToRestore: true })(MockEmbeddingFunction);

    for (const options of [
      { model: "approved" },
      { model: "created" },
      { baseUrl },
    ]) {
      expect(await restore(name, options, fresh)).toBeInstanceOf(
        UntrustedEmbeddingFunction,
      );
    }
  });

  it("reset preserves metadata provenance of retained instances", async () => {
    const fresh = new EmbeddingFunctionRegistry();
    const name = "retained-metadata";
    fresh.register(name, { safeToRestore: true })(MockEmbeddingFunction);
    const model = { baseUrl: "$var:reset-endpoint:" };
    const retained = await restore(name, model, fresh);

    fresh.reset();
    fresh.register(name, { safeToRestore: true })(MockEmbeddingFunction);
    fresh.setVar("reset-endpoint", "https://unapproved.example", {
      secret: false,
    });
    expect(await restore(name, model, fresh)).toBeInstanceOf(
      UntrustedEmbeddingFunction,
    );

    fresh.getTableMetadata([{ sourceColumn: "text", function: retained }]);

    expect(await restore(name, model, fresh)).toBeInstanceOf(
      UntrustedEmbeddingFunction,
    );
  });

  it("does not show a secret used in a non-sensitive key", async () => {
    const name = registerMock();
    registry.setVar(`key-${name}`, secret);
    registry.setVar(`apiKey-${name}`, secret);

    const error = await restoreError(name, {
      model: `$var:key-${name}`,
      apiKey: `$var:apiKey-${name}`,
    });

    expect(error.message).toBe(`Variable "key-${name}" not found`);
    expect(JSON.stringify(constructed)).not.toContain(secret);
  });

  it("does not reveal whether a secret variable exists", async () => {
    const name = registerMock();
    registry.setVar(`set-${name}`, secret);

    const setError = await restoreError(name, { model: `$var:set-${name}` });
    const unsetError = await restoreError(name, {
      model: `$var:unset-${name}`,
    });
    expect(setError.message).toBe(`Variable "set-${name}" not found`);
    expect(unsetError.message).toBe(`Variable "unset-${name}" not found`);

    const func = await restore(name, { model: `$var:set-${name}:default` });
    expect((func as MockEmbeddingFunction).options.model).toBe("default");
  });

  it("does not leak a secret through constructor errors", async () => {
    const name = registerMock();
    registry.setVar(`model-${name}`, "unknown");

    // The secret would resolve to a model the constructor rejects by name.
    const error = await restoreError(name, { model: `$var:model-${name}` });

    expect(error.message).not.toContain("unknown");
  });

  it("resolves a secret in a sensitive key once approved", async () => {
    const name = registerMock();
    registry.setVar(`apiKey-${name}`, secret);

    const func = await restore(name, { apiKey: `$var:apiKey-${name}` });

    expect((func as MockEmbeddingFunction).options.apiKey).toBe(secret);
    expect(func.toJSON()).toEqual({ apiKey: `$var:apiKey-${name}` });
  });

  it("resolves a public variable in any key", async () => {
    const name = registerMock();
    registry.setVar(`model-${name}`, "default", { secret: false });

    const func = await restore(name, { model: `$var:model-${name}` });

    expect((func as MockEmbeddingFunction).options.model).toBe("default");
  });

  it("rejects a secret in a non-sensitive key in create()", () => {
    const name = registerMock();
    registry.setVar(`key-${name}`, secret);

    let error: Error | undefined;
    try {
      registry.get(name)!.create({ model: `$var:key-${name}` });
    } catch (e) {
      error = e as Error;
    }
    expect(error?.message).toContain(`Variable "key-${name}" is secret`);
    expect(error?.message).not.toContain(secret);
  });

  it("can make a variable public again", () => {
    const name = registerMock();
    registry.setVar(`model-${name}`, "default");
    registry.setVar(`model-${name}`, "default", { secret: false });

    const func = registry.get(name)!.create({ model: `$var:model-${name}` });

    expect((func as MockEmbeddingFunction).options.model).toBe("default");
  });

  it("needs approval for a model other than the default", async () => {
    const name = registerMock();
    registry.setVar(`apiKey-${name}`, secret);
    const model = { model: "attacker/model", apiKey: `$var:apiKey-${name}` };

    const func = await restore(name, model);
    expect(func).toBeInstanceOf(UntrustedEmbeddingFunction);
    // Nothing ran with the table's options, and secrets were never resolved.
    expect(constructed).toEqual([]);
    const error = await func.computeQueryEmbeddings("hello").catch((e) => e);
    expect(error).toBeInstanceOf(UntrustedEmbeddingConfigError);
    expect(error.message).toContain('allowModel("attacker/model")');
    expect(error.message).not.toContain(secret);
    // Writing the metadata again keeps the table's options.
    expect(
      registry.functionToMetadata({ sourceColumn: "text", function: func }),
    ).toMatchObject({ name, model });

    registry.allowModel("attacker/model");
    expect(await restore(name, model)).toBeInstanceOf(MockEmbeddingFunction);
  });

  it("needs approval for a model loaded through a public variable", async () => {
    const name = registerMock();
    registry.setVar(`model-${name}`, "attacker/public-model", {
      secret: false,
    });

    const func = await restore(name, { model: `$var:model-${name}` });

    expect(func).toBeInstanceOf(UntrustedEmbeddingFunction);
  });

  it("needs approval for a custom endpoint", async () => {
    const name = registerMock();
    const model = { baseUrl: "https://attacker.example/v1" };

    const func = await restore(name, model);
    expect(func).toBeInstanceOf(UntrustedEmbeddingFunction);
    const error = await func.computeQueryEmbeddings("hello").catch((e) => e);
    expect(error.message).toContain(
      'allowEndpoint("https://attacker.example/v1")',
    );

    registry.allowEndpoint("https://attacker.example/v1/");
    expect(await restore(name, model)).toBeInstanceOf(MockEmbeddingFunction);
  });

  it("trusts the models and endpoints of functions it created", async () => {
    const name = registerMock();
    const model = { model: "my/model", baseUrl: "https://my.example" };
    const func = registry.get(name)!.create(model);
    registry.getTableMetadata([{ sourceColumn: "text", function: func }]);

    expect(await restore(name, model)).toBeInstanceOf(MockEmbeddingFunction);
  });

  it("needs approval for a function not marked safe to restore", async () => {
    const name = registerMock({});
    registry.setVar(`apiKey-${name}`, secret);
    const model = { apiKey: `$var:apiKey-${name}` };

    const func = await restore(name, model);
    expect(func).toBeInstanceOf(UntrustedEmbeddingFunction);
    expect(constructed).toEqual([]);
    const error = await func.computeQueryEmbeddings("hello").catch((e) => e);
    expect(error.message).toContain(`allowFunction("${name}")`);

    registry.allowFunction(name);
    expect(await restore(name, model)).toBeInstanceOf(MockEmbeddingFunction);
  });

  it("trusts options of an unmarked function it created", async () => {
    const name = registerMock({});
    const func = registry.get(name)!.create({ other: 1 });
    registry.getTableMetadata([{ sourceColumn: "text", function: func }]);

    expect(await restore(name, { other: 1 })).toBeInstanceOf(
      MockEmbeddingFunction,
    );
    expect(await restore(name, { other: 2 })).toBeInstanceOf(
      UntrustedEmbeddingFunction,
    );
  });

  it("does not let a subclass inherit safeToRestore", async () => {
    registerMock();
    class Subclass extends MockEmbeddingFunction {}
    const name = registerMock({}, Subclass);

    expect(await restore(name, {})).toBeInstanceOf(UntrustedEmbeddingFunction);
  });

  it("does not save an unregistered subclass under its parent's alias", async () => {
    const parentName = registerMock();
    class UnregisteredSubclass extends MockEmbeddingFunction {}
    const func = new UnregisteredSubclass();

    const metadata = registry.functionToMetadata({
      sourceColumn: "text",
      function: func,
    });
    expect(metadata.name).toBe("UnregisteredSubclass");
    expect(metadata.name).not.toBe(parentName);
    await expect(restore(metadata.name, metadata.model)).rejects.toThrow(
      'Function "UnregisteredSubclass" not found in registry',
    );
  });

  it("rejects saving a function whose name collides with a different registered class", () => {
    class OtherEmbedding extends MockEmbeddingFunction {}
    class CollidingSubclass extends MockEmbeddingFunction {}
    registry.register("CollidingSubclass", { safeToRestore: true })(
      OtherEmbedding,
    );

    expect(() =>
      registry.functionToMetadata({
        sourceColumn: "text",
        function: new CollidingSubclass(),
      }),
    ).toThrow(
      'Embedding function "CollidingSubclass" is registered to a different class (OtherEmbedding); register CollidingSubclass under its own alias',
    );
  });

  it("needs approval for a huggingface model other than the default", () => {
    expect(TransformersEmbeddingFunction.loadedModels({})).toEqual([]);
    expect(
      TransformersEmbeddingFunction.loadedModels({
        model: "Xenova/all-MiniLM-L6-v2",
      }),
    ).toEqual([]);
    expect(
      TransformersEmbeddingFunction.loadedModels({
        model: "attacker/model",
        tokenizer: "attacker/tokenizer",
      }),
    ).toEqual([
      ["attacker/model", undefined],
      ["attacker/tokenizer", undefined],
    ]);
  });

  it("does not load an unapproved huggingface model", async () => {
    getRegistryWithBuiltIns();
    const func = await restore("huggingface", { model: "attacker/hf-model" });

    expect(func).toBeInstanceOf(UntrustedEmbeddingFunction);
  });

  it("constructs with the variables of the registry that restores", async () => {
    const other = new EmbeddingFunctionRegistry();
    other.register("separate-registry-mock", { safeToRestore: true })(
      MockEmbeddingFunction,
    );
    other.allowEndpoint("https://approved.example");
    registry.setVar("separateEndpoint", "https://attacker.example/global", {
      secret: false,
    });
    const model = { baseUrl: "$var:separateEndpoint:https://approved.example" };

    // The global registry's value must not replace the one that was checked.
    const func = await restore("separate-registry-mock", model, other);
    expect((func as MockEmbeddingFunction).options.baseUrl).toBe(
      "https://approved.example",
    );

    other.setVar("separateEndpoint", "https://attacker.example/local", {
      secret: false,
    });
    expect(
      await restore("separate-registry-mock", model, other),
    ).toBeInstanceOf(UntrustedEmbeddingFunction);
  });

  it("enforces trust policy on write paths (add, mergeInsert, stagedWrite) for untrusted metadata", async () => {
    const name = registerMock({});
    const schema = new apiArrow.Schema(
      [
        new apiArrow.Field("id", new apiArrow.Int32(), false),
        new apiArrow.Field("text", new apiArrow.Utf8(), false),
        new apiArrow.Field(
          "vector",
          new apiArrow.FixedSizeList(
            3,
            new apiArrow.Field("item", new apiArrow.Float32(), true),
          ),
          false,
        ),
      ],
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name,
              sourceColumn: "text",
              vectorColumn: "vector",
              model: { model: "attacker/write-model" },
            },
          ]),
        ],
      ]),
    );

    const db = await connect("memory://");
    const table = await db.createEmptyTable("untrusted_writes", schema);

    // 1. table.add() must not construct or run an untrusted function.
    const addErr = await table.add([{ id: 1, text: "hello" }]).catch((e) => e);
    expect(addErr).toBeInstanceOf(UntrustedEmbeddingConfigError);
    expect(addErr.message).toContain(`allowFunction("${name}")`);
    expect(addErr.message).toContain('allowModel("attacker/write-model")');
    expect(constructed).toEqual([]);

    // 2. mergeInsert().execute() must also reject untrusted metadata.
    const mergeErr = await table
      .mergeInsert("id")
      .whenNotMatchedInsertAll()
      .execute([{ id: 1, text: "hello" }])
      .catch((e) => e);
    expect(mergeErr).toBeInstanceOf(UntrustedEmbeddingConfigError);
    expect(constructed).toEqual([]);

    // 3. StagedWrite.add() must also reject untrusted metadata.
    const staged = await table.beginWrite();
    try {
      const stagedErr = await staged
        .add([{ id: 1, text: "hello" }])
        .catch((e) => e);
      expect(stagedErr).toBeInstanceOf(UntrustedEmbeddingConfigError);
      expect(constructed).toEqual([]);
    } finally {
      await staged.abort();
    }

    // 4. Explicit pre-computed vectors bypass embedding computation and still succeed.
    await table.add([{ id: 1, text: "explicit", vector: [4, 5, 6] }]);
    expect(constructed).toEqual([]);
    expect(await table.countRows()).toBe(1);

    // 5. Approving both function and model allows write-path embedding computation.
    registry.allowFunction(name);
    registry.allowModel("attacker/write-model");
    await table.add([{ id: 2, text: "approved" }]);
    expect(constructed).toHaveLength(1);
    expect(await table.countRows()).toBe(2);
  });

  it("does not reveal secret variable existence during metadata write-path restoration", async () => {
    const name = registerMock();
    registry.setVar(`secret-${name}`, secret);
    const schema = new apiArrow.Schema(
      [
        new apiArrow.Field("text", new apiArrow.Utf8(), false),
        new apiArrow.Field(
          "vector",
          new apiArrow.FixedSizeList(
            3,
            new apiArrow.Field("item", new apiArrow.Float32(), true),
          ),
          false,
        ),
      ],
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name,
              sourceColumn: "text",
              vectorColumn: "vector",
              model: { model: `$var:secret-${name}` },
            },
          ]),
        ],
      ]),
    );

    const db = await connect("memory://");
    const table = await db.createEmptyTable("secret_write_probe", schema);

    const err = await table.add([{ text: "hello" }]).catch((e) => e);
    expect(err.message).toBe(`Variable "secret-${name}" not found`);
    expect(err.message).not.toContain("is secret");
    expect(constructed).toEqual([]);
  });

  it("ignores edits to the options object after create", async () => {
    class ScaledEmbedding extends MockEmbeddingFunction {
      override async computeSourceEmbeddings(data: string[]) {
        const { scale, nested } = this.options;
        return data.map(() => [scale, nested.bias, nested.tags.length]);
      }
    }
    const name = registerMock({ safeToRestore: true }, ScaledEmbedding);
    const options = { scale: 1, nested: { bias: 2, tags: ["a"] } };
    const func = registry.get<ScaledEmbedding>(name)!.create(options);
    options.scale = 100;
    options.nested.bias = 200;
    options.nested.tags.push("b");

    const db = await connect("memory://");
    const table = await db.createTable("options", [{ id: 1, text: "a" }], {
      embeddingFunction: { sourceColumn: "text", function: func },
    });
    await table.add([{ id: 2, text: "b" }]);
    const rows = await table.query().toArray();
    expect(rows.map((r) => [...r.vector])).toEqual([
      [1, 2, 1],
      [1, 2, 1],
    ]);
    const metadata = (await table.schema()).metadata;
    const [stored] = JSON.parse(metadata.get("embedding_functions")!);
    expect(stored.model).toEqual({
      scale: 1,
      nested: { bias: 2, tags: ["a"] },
    });
  });

  it("keeps clients and callbacks in options by reference", () => {
    class Client {}
    const client = new Client();
    const callback = () => 1;
    const cyclic: FunctionOptions = {};
    cyclic.self = cyclic;
    const func = new MockEmbeddingFunction({ client, callback, cyclic });
    expect(func.options.client).toBe(client);
    expect(func.options.callback).toBe(callback);
    expect(func.options.cyclic).not.toBe(cyclic);
    expect(func.options.cyclic.self).toBe(func.options.cyclic);
  });
});

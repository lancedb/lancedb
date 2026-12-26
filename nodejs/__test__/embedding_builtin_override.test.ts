// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import type { Float } from "../lancedb/arrow";
import type { OpenAIEmbeddingFunction } from "../lancedb/embedding/openai";
import type {
  EmbeddingFunctionRegistry,
  RegisterOptions,
} from "../lancedb/embedding/registry";

type ArrowModule = typeof import("../lancedb/arrow");
type EmbeddingModule = typeof import("../lancedb/embedding");
type OpenAIModule = typeof import("../lancedb/embedding/openai");
type RegistryModule = typeof import("../lancedb/embedding/registry");

const globalRegistryKey = Symbol.for(
  "@lancedb/lancedb::embedding-function-registry::v1",
);

describe("built-in embedding provider overrides", () => {
  const registries: EmbeddingFunctionRegistry[] = [];

  afterEach(() => {
    for (const registry of registries) {
      registry.reset();
    }
    registries.length = 0;
    delete (globalThis as Record<symbol, unknown>)[globalRegistryKey];
  });

  function loadIsolated() {
    let arrow!: ArrowModule;
    let embedding!: EmbeddingModule;
    let registryMod!: RegistryModule;

    jest.isolateModules(() => {
      arrow = require("../lancedb/arrow") as ArrowModule;
      embedding = require("../lancedb/embedding") as EmbeddingModule;
      registryMod = require("../lancedb/embedding/registry") as RegistryModule;
    });

    const registry = registryMod.getRegistry();
    registries.push(registry);

    class CustomEmbedding extends embedding.EmbeddingFunction<string> {
      readonly marker = "custom";

      ndims(): number {
        return 3;
      }

      embeddingDataType(): Float {
        return new arrow.Float32();
      }

      async computeSourceEmbeddings(data: string[]): Promise<number[][]> {
        return data.map(() => [1, 2, 3]);
      }
    }

    return {
      arrow,
      embedding,
      registryMod,
      registry,
      CustomEmbedding,
    };
  }

  async function restoreFromMetadata(
    registry: EmbeddingFunctionRegistry,
    name: string,
    model: Record<string, unknown>,
  ) {
    const parsed = await registry.parseFunctions(
      new Map([
        [
          "embedding_functions",
          JSON.stringify([
            {
              name,
              sourceColumn: "text",
              vectorColumn: "vector",
              model,
            },
          ]),
        ],
      ]),
    );
    return parsed.get("vector")!.function;
  }

  it.each([
    { provider: "openai", via: "registry.register", trigger: "getRegistry" },
    { provider: "openai", via: "register", trigger: "LanceSchema" },
    {
      provider: "huggingface",
      via: "registry.register",
      trigger: "getRegistry",
    },
    { provider: "huggingface", via: "register", trigger: "LanceSchema" },
    {
      provider: "voyageai",
      via: "registry.register",
      trigger: "getRegistry",
    },
    { provider: "voyageai", via: "register", trigger: "LanceSchema" },
    { provider: "ollama", via: "registry.register", trigger: "getRegistry" },
    { provider: "ollama", via: "register", trigger: "LanceSchema" },
  ] as const)(
    "preserves pre-registered $provider via $via before $trigger",
    ({ provider, via, trigger }) => {
      const { arrow, embedding, registryMod, registry, CustomEmbedding } =
        loadIsolated();

      if (via === "registry.register") {
        registry.register(provider)(CustomEmbedding);
      } else {
        registryMod.register(provider)(CustomEmbedding);
      }

      if (trigger === "getRegistry") {
        expect(() => embedding.getRegistry()).not.toThrow();
      } else {
        const instance = new CustomEmbedding();
        expect(() =>
          embedding.LanceSchema({
            text: instance.sourceField(new arrow.Utf8()),
            vector: instance.vectorField(),
          }),
        ).not.toThrow();
      }

      const created =
        registry.get<InstanceType<typeof CustomEmbedding>>(provider)!;
      expect(created).toBeDefined();
      expect(created.create()).toBeInstanceOf(CustomEmbedding);

      const otherProvider = provider === "openai" ? "huggingface" : "openai";
      expect(registry.get(otherProvider)).toBeDefined();
    },
  );

  it.each([
    { registerOptions: undefined, trigger: "getRegistry" },
    { registerOptions: { safeToRestore: false }, trigger: "getRegistry" },
    { registerOptions: undefined, trigger: "LanceSchema" },
    { registerOptions: { safeToRestore: false }, trigger: "LanceSchema" },
  ] as {
    registerOptions: RegisterOptions | undefined;
    trigger: "getRegistry" | "LanceSchema";
  }[])(
    "does not mark pre-registered openai ($registerOptions) as safeToRestore on $trigger",
    async ({ registerOptions, trigger }) => {
      const { arrow, embedding, registry, CustomEmbedding } = loadIsolated();

      registry.register("openai", registerOptions)(CustomEmbedding);

      if (trigger === "getRegistry") {
        expect(embedding.getRegistry()).toBe(registry);
      } else {
        const instance = new CustomEmbedding();
        embedding.LanceSchema({
          text: instance.sourceField(new arrow.Utf8()),
          vector: instance.vectorField(),
        });
      }

      expect(registry.get("openai")!.create()).toBeInstanceOf(CustomEmbedding);

      const restored = await restoreFromMetadata(registry, "openai", {
        model: "untrusted-metadata-option",
      });
      expect(restored).toBeInstanceOf(embedding.UntrustedEmbeddingFunction);
      await expect(restored.computeQueryEmbeddings("hello")).rejects.toThrow(
        embedding.UntrustedEmbeddingConfigError,
      );
    },
  );

  it("preserves custom openai registered after registry.reset() on getRegistry and LanceSchema", async () => {
    const { arrow, embedding, registry, CustomEmbedding } = loadIsolated();

    embedding.getRegistry();
    expect(registry.get("openai")).toBeDefined();
    expect(registry.get("huggingface")).toBeDefined();
    expect(registry.get("voyageai")).toBeDefined();
    expect(registry.get("ollama")).toBeDefined();

    registry.reset();
    expect(registry.length()).toBe(0);

    registry.register("openai", { safeToRestore: false })(CustomEmbedding);

    expect(() => embedding.getRegistry()).not.toThrow();
    const instance = new CustomEmbedding();
    expect(() =>
      embedding.LanceSchema({
        text: instance.sourceField(new arrow.Utf8()),
        vector: instance.vectorField(),
      }),
    ).not.toThrow();

    expect(registry.get("openai")!.create()).toBeInstanceOf(CustomEmbedding);
    expect(registry.get("huggingface")).toBeDefined();

    const restored = await restoreFromMetadata(registry, "openai", {
      model: "untrusted-metadata-option",
    });
    expect(restored).toBeInstanceOf(embedding.UntrustedEmbeddingFunction);
  });

  it("restores both built-in providers when reset() is followed by getRegistry() without overrides", async () => {
    let openaiMod!: OpenAIModule;
    let embedding!: EmbeddingModule;
    let registry!: EmbeddingFunctionRegistry;
    let openaiInstance!: OpenAIEmbeddingFunction;

    const previousApiKey = process.env.OPENAI_API_KEY;
    process.env.OPENAI_API_KEY = "test";
    try {
      jest.isolateModules(() => {
        embedding = require("../lancedb/embedding") as EmbeddingModule;
        const registryMod =
          require("../lancedb/embedding/registry") as RegistryModule;
        registry = registryMod.getRegistry();
        registries.push(registry);

        expect(embedding.getRegistry()).toBe(registry);
        expect(registry.get("openai")).toBeDefined();
        expect(registry.get("huggingface")).toBeDefined();
        expect(registry.get("voyageai")).toBeDefined();
        expect(registry.get("ollama")).toBeDefined();

        registry.reset();
        expect(registry.length()).toBe(0);
        expect(registry.get("openai")).toBeUndefined();
        expect(registry.get("huggingface")).toBeUndefined();
        expect(registry.get("voyageai")).toBeUndefined();
        expect(registry.get("ollama")).toBeUndefined();

        expect(embedding.getRegistry()).toBe(registry);
        expect(registry.get("openai")).toBeDefined();
        expect(registry.get("huggingface")).toBeDefined();
        expect(registry.get("voyageai")).toBeDefined();
        expect(registry.get("ollama")).toBeDefined();

        openaiMod = require("../lancedb/embedding/openai") as OpenAIModule;
        openaiInstance = registry
          .get<OpenAIEmbeddingFunction>("openai")!
          .create();
      });
    } finally {
      if (previousApiKey === undefined) {
        delete process.env.OPENAI_API_KEY;
      } else {
        process.env.OPENAI_API_KEY = previousApiKey;
      }
    }

    expect(openaiInstance).toBeInstanceOf(openaiMod.OpenAIEmbeddingFunction);

    const restoredHf = await restoreFromMetadata(registry, "huggingface", {
      model: "attacker/hf-model",
    });
    expect(restoredHf).toBeInstanceOf(embedding.UntrustedEmbeddingFunction);
  });
});

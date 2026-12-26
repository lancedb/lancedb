// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Field, Schema } from "../arrow";
import { sanitizeType } from "../sanitize";
import { EmbeddingFunction } from "./embedding_function";
import {
  EmbeddingFunctionConfig,
  EmbeddingFunctionRegistry,
  getRegistry as getGlobalRegistry,
  registerBuiltIn,
} from "./registry";

type OpenAIModule = typeof import("./openai");
type TransformersModule = typeof import("./transformers");
type VoyageAIModule = typeof import("./voyageai");

export {
  FieldOptions,
  EmbeddingFunction,
  TextEmbeddingFunction,
  FunctionOptions,
  EmbeddingFunctionConstructor,
  UntrustedEmbeddingConfigError,
  UntrustedEmbeddingFunction,
} from "./embedding_function";

export {
  EmbeddingFunctionRegistry,
  parseEmbeddingMetadata,
  register,
} from "./registry";
export type {
  CreateReturnType,
  EmbeddingFunctionConfig,
  EmbeddingFunctionCreate,
  EmbeddingMetadataEntry,
  RegisterOptions,
  ResolvedEmbeddingFunctionConfig,
  SetVarOptions,
} from "./registry";

function initializeBuiltInProviders() {
  const registry = getGlobalRegistry();
  if (!registry.get("openai")) {
    const { OpenAIEmbeddingFunction } = require("./openai") as OpenAIModule;
    registerBuiltIn("openai", OpenAIEmbeddingFunction);
  }
  if (!registry.get("huggingface")) {
    const { TransformersEmbeddingFunction } =
      require("./transformers") as TransformersModule;
    registerBuiltIn("huggingface", TransformersEmbeddingFunction);
  }
  if (!registry.get("voyageai")) {
    const { VoyageAIEmbeddingFunction } =
      require("./voyageai") as VoyageAIModule;
    registerBuiltIn("voyageai", VoyageAIEmbeddingFunction);
  }
}

/**
 * Get the global embedding function registry.
 *
 * LanceDB built-in providers are initialized when this public API is first
 * used, so importing the root package does not change automatic search
 * selection for tables without embedding metadata.
 */
export function getRegistry(): EmbeddingFunctionRegistry {
  initializeBuiltInProviders();
  return getGlobalRegistry();
}

/**
 * Create a schema with embedding functions.
 *
 * When a source field has no matching `vectorField()`, `createTable` adds the
 * missing `vector` field if there are rows and the embedding function or a
 * supplied vector provides its width. Empty tables have only the declared
 * fields. Declare the vector field with `vectorField()` or add the column before
 * writing rows that need embeddings.
 *
 * @param fields
 * @returns Schema
 * @example
 * ```ts
 * class MyEmbeddingFunction extends EmbeddingFunction {
 * // ...
 * }
 * const func = new MyEmbeddingFunction();
 * const schema = LanceSchema({
 *   id: new Int32(),
 *   text: func.sourceField(new Utf8()),
 *   vector: func.vectorField(),
 *   // optional: specify the datatype and/or dimensions
 *   vector2: func.vectorField({ datatype: new Float32(), dims: 3}),
 * });
 *
 * const table = await db.createTable("my_table", data, { schema });
 * ```
 */
export function LanceSchema(
  fields: Record<string, [object, Map<string, EmbeddingFunction>] | object>,
): Schema {
  const arrowFields: Field[] = [];

  const embeddingFunctions = new Map<
    EmbeddingFunction,
    { sourceColumns: string[]; vectorColumns: string[] }
  >();
  Object.entries(fields).forEach(([key, value]) => {
    if (Array.isArray(value)) {
      const [dtype, metadata] = value as [
        object,
        Map<string, EmbeddingFunction>,
      ];
      arrowFields.push(new Field(key, sanitizeType(dtype), true));
      parseEmbeddingFunctions(embeddingFunctions, key, metadata);
    } else {
      arrowFields.push(new Field(key, sanitizeType(value), true));
    }
  });
  const configs: EmbeddingFunctionConfig[] = [];
  for (const [func, { sourceColumns, vectorColumns }] of embeddingFunctions) {
    if (sourceColumns.length === 0) {
      // A vectorField without a bound sourceField cannot produce a valid embedding config.
      continue;
    }
    if (sourceColumns.length === 1) {
      const sourceColumn = sourceColumns[0];
      if (vectorColumns.length === 0) {
        configs.push({ sourceColumn, function: func });
      } else {
        for (const vectorColumn of vectorColumns) {
          configs.push({ sourceColumn, vectorColumn, function: func });
        }
      }
    } else if (vectorColumns.length === sourceColumns.length) {
      for (let i = 0; i < sourceColumns.length; i++) {
        configs.push({
          sourceColumn: sourceColumns[i],
          vectorColumn: vectorColumns[i],
          function: func,
        });
      }
    } else {
      throw new Error(
        `Embedding function is bound to multiple source columns (${sourceColumns.join(", ")}) and ${vectorColumns.length} vector column(s) (${vectorColumns.join(", ")}); use matching counts to pair them in declaration order or separate embedding function instances.`,
      );
    }
  }
  const seenVectorColumns = new Set<string>();
  for (const config of configs) {
    const vectorColumn = config.vectorColumn ?? "vector";
    if (seenVectorColumns.has(vectorColumn)) {
      throw new Error(
        `Multiple embedding configs claim vector column "${vectorColumn}"`,
      );
    }
    seenVectorColumns.add(vectorColumn);
  }
  const registry = getRegistry();
  const metadata = registry.getTableMetadata(configs);
  const schema = new Schema(arrowFields, metadata);
  return schema;
}

function parseEmbeddingFunctions(
  embeddingFunctions: Map<
    EmbeddingFunction,
    { sourceColumns: string[]; vectorColumns: string[] }
  >,
  key: string,
  metadata: Map<string, EmbeddingFunction>,
): void {
  if (metadata.has("source_column_for")) {
    const embedFunction = metadata.get("source_column_for")!;
    const current = embeddingFunctions.get(embedFunction) ?? {
      sourceColumns: [],
      vectorColumns: [],
    };
    current.sourceColumns.push(key);
    embeddingFunctions.set(embedFunction, current);
  } else if (metadata.has("vector_column_for")) {
    const embedFunction = metadata.get("vector_column_for")!;
    const current = embeddingFunctions.get(embedFunction) ?? {
      sourceColumns: [],
      vectorColumns: [],
    };
    current.vectorColumns.push(key);
    embeddingFunctions.set(embedFunction, current);
  }
}

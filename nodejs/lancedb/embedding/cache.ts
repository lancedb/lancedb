// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  type EmbeddingFunction,
  UntrustedEmbeddingFunction,
} from "./embedding_function";
import {
  EmbeddingFunctionRegistry,
  type EmbeddingMetadataEntry,
  configKey,
  getRegistry,
} from "./registry";

type CachedEmbeddingEntry = {
  registry: EmbeddingFunctionRegistry;
  parseFunctions: EmbeddingFunctionRegistry["parseFunctions"];
  generation: number;
  name: string;
  configJson: string;
  promise?: Promise<EmbeddingFunction>;
  instance?: EmbeddingFunction;
  pendingSettlements: number;
};

/** @ignore */
export interface DeferredEmbeddingResolution {
  function: EmbeddingFunction;
  commit(): void;
  discard(): void;
}

function noop(): void {
  // Intentionally empty callback for cached or uncacheable entries.
}

/**
 * @ignore
 * Keeps restored embedding functions alive for the lifetime of a table handle.
 *
 * Writes and queries share it so repeated calls reuse one instance per vector
 * column. Concurrent restores for the same column share one in-flight promise.
 */
export class TableEmbeddingFunctionCache {
  #entries = new Map<string, CachedEmbeddingEntry>();

  #isFresh(
    cached: CachedEmbeddingEntry,
    registry: EmbeddingFunctionRegistry,
    generation: number,
    name: string,
    configJson: string,
  ): boolean {
    return (
      cached.registry === registry &&
      cached.parseFunctions === registry.parseFunctions &&
      cached.generation === generation &&
      cached.name === name &&
      cached.configJson === configJson
    );
  }

  async #acquire(
    entry: EmbeddingMetadataEntry,
    autoCommit: boolean,
    emptyError?: string,
  ): Promise<DeferredEmbeddingResolution> {
    const registry = getRegistry();
    const key = entry.vectorColumn;

    // Bypass the cache when parseFunctions is monkey-patched so test stubs
    // always run directly instead of being stored as cached entries.
    if (
      registry.parseFunctions !==
      EmbeddingFunctionRegistry.prototype.parseFunctions
    ) {
      this.#entries.delete(key);
      const resolved = await registry.parseFunctions(
        new Map([["embedding_functions", JSON.stringify([entry])]]),
      );
      const config = resolved.get(key) ?? resolved.values().next().value;
      if (!config) {
        throw new Error(
          emptyError ?? `No embedding function resolved for column "${key}"`,
        );
      }
      return {
        function: config.function,
        commit: noop,
        discard: noop,
      };
    }

    const generation = registry.cacheGeneration;
    const name = entry.name;
    const configJson = configKey(name, entry.model ?? {});

    let cached = this.#entries.get(key);
    if (
      cached !== undefined &&
      !this.#isFresh(cached, registry, generation, name, configJson)
    ) {
      this.#entries.delete(key);
      cached = undefined;
    }

    if (cached?.instance !== undefined) {
      return {
        function: cached.instance,
        commit: noop,
        discard: noop,
      };
    }

    if (cached === undefined || cached.promise === undefined) {
      const parseFunctions = registry.parseFunctions;
      const next: CachedEmbeddingEntry = {
        registry,
        parseFunctions,
        generation,
        name,
        configJson,
        pendingSettlements: 0,
      };
      next.promise = Promise.resolve()
        .then(() =>
          parseFunctions.call(
            registry,
            new Map([["embedding_functions", JSON.stringify([entry])]]),
          ),
        )
        .then((resolved) => {
          const config = resolved.get(key) ?? resolved.values().next().value;
          if (!config) {
            throw new Error(
              emptyError ??
                `No embedding function resolved for column "${key}"`,
            );
          }
          return config.function;
        })
        .then(
          (func) => {
            if (func instanceof UntrustedEmbeddingFunction) {
              if (this.#entries.get(key) === next) {
                this.#entries.delete(key);
              }
            } else if (autoCommit && this.#entries.get(key) === next) {
              next.instance = func;
              next.promise = undefined;
            }
            return func;
          },
          (error) => {
            if (this.#entries.get(key) === next) {
              this.#entries.delete(key);
            }
            throw error;
          },
        );
      this.#entries.set(key, next);
      cached = next;
    }

    const current = cached;
    current.pendingSettlements += 1;
    let func: EmbeddingFunction;
    try {
      func = await current.promise!;
    } catch (error) {
      current.pendingSettlements -= 1;
      throw error;
    }

    if (func instanceof UntrustedEmbeddingFunction) {
      current.pendingSettlements -= 1;
      return {
        function: func,
        commit: noop,
        discard: noop,
      };
    }

    let settled = false;
    const settle = (): boolean => {
      if (settled) {
        return false;
      }
      settled = true;
      current.pendingSettlements -= 1;
      return true;
    };

    return {
      function: func,
      commit: () => {
        if (!settle()) {
          return;
        }
        if (this.#entries.get(key) === current) {
          current.instance = func;
          current.promise = undefined;
        }
      },
      discard: () => {
        if (!settle()) {
          return;
        }
        if (
          this.#entries.get(key) === current &&
          current.instance === undefined &&
          current.pendingSettlements === 0
        ) {
          this.#entries.delete(key);
        }
      },
    };
  }

  /** Resolve and cache an embedding function for a column. */
  async resolve(entry: EmbeddingMetadataEntry): Promise<EmbeddingFunction> {
    const resolved = await this.#acquire(entry, true);
    resolved.commit();
    return resolved.function;
  }

  /**
   * Resolve an embedding function for a column, deferring cache promotion
   * until the caller invokes `commit()`. Call `discard()` if the caller aborts
   * before committing.
   */
  async resolveDeferred(
    entry: EmbeddingMetadataEntry,
    emptyError?: string,
  ): Promise<DeferredEmbeddingResolution> {
    return await this.#acquire(entry, false, emptyError);
  }

  /** Drop cached entries for columns that no longer have embedding metadata. */
  retain(activeColumns: Iterable<string>): void {
    const keep = new Set(activeColumns);
    for (const column of this.#entries.keys()) {
      if (!keep.has(column)) {
        this.#entries.delete(column);
      }
    }
  }

  /** Clear all cached embedding functions. */
  clear(): void {
    this.#entries.clear();
  }
}

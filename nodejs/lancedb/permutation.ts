// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Connection, LocalConnection } from "./connection.js";
import { bindErrorTranslator } from "./errors";
import {
  PermutationBuilder as NativePermutationBuilder,
  Table as NativeTable,
  ShuffleOptions,
  SplitCalculatedOptions,
  SplitHashOptions,
  SplitRandomOptions,
  SplitSequentialOptions,
  permutationBuilder as nativePermutationBuilder,
} from "./native.js";
import { LocalTable, Table } from "./table";

function copyOptionArray<T>(values: T[]): T[];
function copyOptionArray<T>(values: T[] | undefined): T[] | undefined;
function copyOptionArray<T>(values: T[] | undefined): T[] | undefined {
  if (values == null) {
    return values;
  }
  if (!Array.isArray(values)) {
    throw new TypeError("Expected an array option");
  }
  // Read indices directly so caller-defined iterators and array methods are bypassed.
  const copy: T[] = [];
  const length = values.length;
  for (let i = 0; i < length; i++) {
    copy.push(values[i]);
  }
  return copy;
}

function validateInteger(value: number, name: string, minimum: 0 | 1): void {
  if (value < 0) {
    throw new RangeError(`${name} must be non-negative, got ${value}`);
  }
  if (!Number.isSafeInteger(value)) {
    throw new RangeError(`${name} must be a safe integer`);
  }
  if (value < minimum) {
    throw new RangeError(`${name} must be greater than 0`);
  }
}

/**
 * A PermutationBuilder for creating data permutations with splits, shuffling, and filtering.
 *
 * This class provides a TypeScript wrapper around the native Rust PermutationBuilder,
 * offering methods to configure data splits, shuffling, and filtering before executing
 * the permutation to create a new table.
 */
export class PermutationBuilder {
  private inner: NativePermutationBuilder;

  /**
   * @hidden
   */
  constructor(inner: NativePermutationBuilder) {
    this.inner = bindErrorTranslator(inner);
  }

  /**
   * Configure the permutation to be persisted.
   *
   * @param connection - The connection to persist the permutation to
   * @param tableName - The name of the table to create
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * builder.persist(connection, "permutation_table");
   * ```
   */
  persist(connection: Connection, tableName: string): PermutationBuilder {
    const localConnection = connection as LocalConnection;
    const newInner = this.inner.persist(localConnection.inner, tableName);
    return new PermutationBuilder(newInner);
  }

  /**
   * Configure random splits for the permutation.
   *
   * @param options - Configuration for random splitting
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * // Split by ratios
   * builder.splitRandom({ ratios: [0.7, 0.3], seed: 42 });
   *
   * // Split by counts
   * builder.splitRandom({ counts: [1000, 500], seed: 42 });
   *
   * // Split with fixed size
   * builder.splitRandom({ fixed: 100, seed: 42 });
   * ```
   */
  splitRandom(options: SplitRandomOptions): PermutationBuilder {
    const normalized = {
      ratios: copyOptionArray(options.ratios),
      counts: copyOptionArray(options.counts),
      fixed: options.fixed,
      seed: options.seed,
      clumpSize: options.clumpSize,
      splitNames: copyOptionArray(options.splitNames),
    };
    for (const count of normalized.counts ?? []) {
      validateInteger(count, "counts", 1);
    }
    validateInteger(normalized.fixed ?? 1, "fixed", 1);
    validateInteger(normalized.seed ?? 0, "seed", 0);
    validateInteger(normalized.clumpSize ?? 1, "clumpSize", 1);
    const newInner = this.inner.splitRandom(normalized);
    return new PermutationBuilder(newInner);
  }

  /**
   * Configure hash-based splits for the permutation.
   *
   * @param options - Configuration for hash-based splitting
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * builder.splitHash({
   *   columns: ["user_id"],
   *   splitWeights: [70, 30],
   *   discardWeight: 0
   * });
   * ```
   */
  splitHash(options: SplitHashOptions): PermutationBuilder {
    const normalized = {
      columns: copyOptionArray(options.columns),
      splitWeights: copyOptionArray(options.splitWeights),
      discardWeight: options.discardWeight,
      splitNames: copyOptionArray(options.splitNames),
    };
    for (const weight of normalized.splitWeights ?? []) {
      validateInteger(weight, "splitWeights", 1);
    }
    validateInteger(normalized.discardWeight ?? 0, "discardWeight", 0);
    const newInner = this.inner.splitHash(normalized);
    return new PermutationBuilder(newInner);
  }

  /**
   * Configure sequential splits for the permutation.
   *
   * @param options - Configuration for sequential splitting
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * // Split by ratios
   * builder.splitSequential({ ratios: [0.8, 0.2] });
   *
   * // Split by counts
   * builder.splitSequential({ counts: [800, 200] });
   *
   * // Split with fixed size
   * builder.splitSequential({ fixed: 1000 });
   * ```
   */
  splitSequential(options: SplitSequentialOptions): PermutationBuilder {
    const normalized = {
      ratios: copyOptionArray(options.ratios),
      counts: copyOptionArray(options.counts),
      fixed: options.fixed,
      splitNames: copyOptionArray(options.splitNames),
    };
    for (const count of normalized.counts ?? []) {
      validateInteger(count, "counts", 1);
    }
    validateInteger(normalized.fixed ?? 1, "fixed", 1);
    const newInner = this.inner.splitSequential(normalized);
    return new PermutationBuilder(newInner);
  }

  /**
   * Configure calculated splits for the permutation.
   *
   * @param options - Configuration for calculated splitting
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * builder.splitCalculated({ calculation: "user_id % 3" });
   * ```
   */
  splitCalculated(options: SplitCalculatedOptions): PermutationBuilder {
    const newInner = this.inner.splitCalculated(options);
    return new PermutationBuilder(newInner);
  }

  /**
   * Configure shuffling for the permutation.
   *
   * @param options - Configuration for shuffling
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * // Basic shuffle
   * builder.shuffle({ seed: 42 });
   *
   * // Shuffle with clump size
   * builder.shuffle({ seed: 42, clumpSize: 10 });
   * ```
   */
  shuffle(options: ShuffleOptions): PermutationBuilder {
    const normalized = { seed: options.seed, clumpSize: options.clumpSize };
    validateInteger(normalized.seed ?? 0, "seed", 0);
    validateInteger(normalized.clumpSize ?? 1, "clumpSize", 1);
    const newInner = this.inner.shuffle(normalized);
    return new PermutationBuilder(newInner);
  }

  /**
   * Configure filtering for the permutation.
   *
   * @param filter - SQL filter expression
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * builder.filter("age > 18 AND status = 'active'");
   * ```
   */
  filter(filter: string): PermutationBuilder {
    const newInner = this.inner.filter(filter);
    return new PermutationBuilder(newInner);
  }

  /**
   * Control whether the filter may be evaluated with scalar indexes, both in
   * the scan that loads row ids and in the row count.
   *
   * By default, a scalar index on a filtered column is used when one is
   * available. `useScalarIndex(false)` evaluates the filter by scanning the
   * column data instead, which can be faster for filters that select a large
   * share of the table. The permutation contains the same rows either way.
   * See `Query.useScalarIndex` for the limits of this option.
   *
   * @param enabled - `false` evaluates the filter without scalar indexes.
   * @returns A new PermutationBuilder instance
   */
  useScalarIndex(enabled: boolean = true): PermutationBuilder {
    const newInner = this.inner.useScalarIndex(enabled);
    return new PermutationBuilder(newInner);
  }

  /**
   * Evaluate the filter without the named scalar indexes, both in the scan
   * that loads row ids and in the row count.
   *
   * Other scalar indexes are still used, and the permutation contains the
   * same rows either way. Each call replaces the names given before. A name
   * that is not an index of the table fails {@link PermutationBuilder#execute}.
   * See `Query.ignoredScalarIndices` for the limits of this option.
   *
   * @param names - Names of the scalar indexes to skip
   * @returns A new PermutationBuilder instance
   * @example
   * ```ts
   * builder.filter("task = 't42' AND ts < 1700000000").ignoredScalarIndices([
   *   "ts_idx",
   * ]);
   * ```
   */
  ignoredScalarIndices(names: string[]): PermutationBuilder {
    const newInner = this.inner.ignoredScalarIndices(copyOptionArray(names));
    return new PermutationBuilder(newInner);
  }

  /**
   * Execute the permutation and create the destination table.
   *
   * @returns A Promise that resolves to the new Table instance
   * @example
   * ```ts
   * const permutationTable = await builder.execute();
   * console.log(`Created table: ${permutationTable.name}`);
   * ```
   */
  async execute(): Promise<Table> {
    const nativeTable: NativeTable = await this.inner.execute();
    return new LocalTable(nativeTable);
  }
}

/**
 * Create a permutation builder for the given table.
 *
 * Call {@link PermutationBuilder.persist} before {@link PermutationBuilder.execute}
 * to store the plan as an Embedded table, then read the pinned rows with
 * {@link PermutationReader.fromTables}.
 *
 * @param table - The source table to create a permutation from
 * @returns A PermutationBuilder instance
 * @example
 * ```ts
 * const builder = permutationBuilder(sourceTable)
 *   .splitRandom({ ratios: [0.8, 0.2], seed: 42 })
 *   .shuffle({ seed: 123 });
 *
 * const planTable = await builder.execute();
 * ```
 */
export function permutationBuilder(table: Table): PermutationBuilder {
  // Extract the inner native table from the TypeScript wrapper
  const localTable = table as LocalTable;
  // Access inner through type assertion since it's private
  const nativeBuilder = nativePermutationBuilder(
    // biome-ignore lint/suspicious/noExplicitAny: need access to private variable
    (localTable as any).inner,
  );
  return new PermutationBuilder(nativeBuilder);
}

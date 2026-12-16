// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

/**
 * Lance write parameters for table creation on LanceDB Embedded connections.
 *
 * Configures file sizing for the initial write during `createTable` or
 * `createEmptyTable`. Does not persist to later `table.add` calls, and
 * throws an unsupported error when set on LanceDB Enterprise connections.
 */
export interface LanceWriteParams {
  /** Maximum number of rows per Lance data file. Must be a positive integer up to 4294967295. */
  maxRowsPerFile?: number;
  /** Maximum number of rows per row group within a legacy v1 Lance data file. Ignored for v2 writes, including the default format. Must be a positive integer. */
  maxRowsPerGroup?: number;
  /** Soft maximum size in bytes per Lance data file. Must be a positive integer. */
  maxBytesPerFile?: number;
}

/**
 * Lance read parameters for opening a table on LanceDB Embedded connections.
 *
 * Configures per-table cache sizes in bytes. Setting either cache size creates
 * an independent table-scoped cache derived from the connection's `Session`
 * (retaining its read-memory budget, spill store, and object-store registry)
 * rather than sharing the connection's caches; prefer configuring a shared
 * `Session` on `connect` when budgeting cache memory across tables. Set a cache
 * size to `0` to disable that cache. Throws an unsupported error when set on
 * LanceDB Enterprise connections.
 */
export interface LanceReadParams {
  /** Size of the index cache in bytes. Must be a non-negative integer; `0` disables the cache. */
  indexCacheSizeBytes?: number;
  /** Size of the metadata cache in bytes. Must be a non-negative integer; `0` disables the cache. */
  metadataCacheSizeBytes?: number;
}

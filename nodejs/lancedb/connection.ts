// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  Data,
  Field,
  Schema,
  SchemaLike,
  TableLike,
  ensureNestedFieldsExist,
  firstListLength,
  isArrowTable,
  isFixedSizeList,
  makeArrowTable,
  resolveBlobInputs,
} from "./arrow";
import {
  Table as ArrowTable,
  fromTableToBuffer,
  makeEmptyTable,
} from "./arrow";
import type { LanceReadParams, LanceWriteParams } from "./connection_params";
import { TableEmbeddingFunctionCache } from "./embedding/cache";
import {
  UntrustedEmbeddingFunction,
  untrustedEmbeddingConfigError,
} from "./embedding/embedding_function";
import {
  EmbeddingFunctionConfig,
  getRegistry,
  parseEmbeddingMetadata,
} from "./embedding/registry";
import { bindErrorTranslator } from "./errors";
import { closeHandle, withHandle } from "./handle";
import { Job } from "./job";
import { Listing, ListingOptions, validateListingOptions } from "./listing";
import {
  MaterializedView,
  MaterializedViewSelect,
  normalizeSelect,
  validateNonNegativeInteger,
  validateU32Integer,
} from "./materialized_view";
import { Connection as LanceDbConnection } from "./native";
import type {
  CreateNamespaceResponse,
  DescribeNamespaceResponse,
  DropNamespaceResponse,
  JobInfo,
} from "./native";
import { ViewDescription, viewDescriptionFromNative } from "./view";
export type {
  CreateNamespaceResponse,
  DescribeNamespaceResponse,
  DropNamespaceResponse,
};
import { sanitizeSchema, sanitizeTable } from "./sanitize";
import { LocalTable, Table } from "./table";

export interface CreateTableOptions {
  /**
   * The mode to use when creating the table.
   *
   * If this is set to "create" and the table already exists then either
   * an error will be thrown or, if existOk is true, then nothing will
   * happen.  Any provided data will be ignored.
   *
   * If this is set to "overwrite" then any existing table will be replaced.
   *
   * If this is set to "exist_ok" then an existing table is opened and any
   * provided data is ignored.
   */
  mode: "create" | "overwrite" | "exist_ok";
  /**
   * If this is true and the table already exists and the mode is "create"
   * then no error will be raised.
   */
  existOk: boolean;

  /**
   * Configuration for object storage.
   *
   * Options already set on the connection will be inherited by the table,
   * but can be overridden here.
   *
   * The available options are described at https://docs.lancedb.com/storage/
   */
  storageOptions?: Record<string, string>;

  /**
   * The version of the data storage format to use.
   *
   * The default is `stable`.
   * Set to "legacy" to use the old format.
   *
   * @deprecated Pass `new_table_data_storage_version` to storageOptions instead.
   */
  dataStorageVersion?: string;

  /**
   * Use the new V2 manifest paths. These paths provide more efficient
   * opening of datasets with many versions on object stores.  WARNING:
   * turning this on will make the dataset unreadable for older versions
   * of LanceDB (prior to 0.10.0). To migrate an existing dataset, instead
   * use the {@link LocalTable#migrateManifestPathsV2} method.
   *
   * @deprecated Pass `new_table_enable_v2_manifest_paths` to storageOptions instead.
   */
  enableV2ManifestPaths?: boolean;

  /**
   * The schema of the new table.
   *
   * If the data is an Arrow table, its columns keep the types they have there,
   * also if this schema declares others.  Build the Arrow columns with the types
   * you want to store.  The exception is a vector column whose missing vectors an
   * embedding function fills in: it can be converted to a `FixedSizeList`.  Arrays
   * of records are converted to this schema: a field that no record sets is null,
   * and a struct that a record leaves out gets null children.  Pass `null` for an
   * optional struct whose children are not nullable.
   */
  schema?: SchemaLike;
  embeddingFunction?: EmbeddingFunctionConfig;

  /** Lance write parameters for the initial table creation write (Embedded only). */
  writeParams?: LanceWriteParams;

  /**
   * Allow writing external blob URIs whose path falls outside the connection's
   * registered `base_paths`. Defaults to `false`.
   *
   * Note: This stores a URI reference rather than copying blob bytes; the
   * referenced object must remain accessible at that URI when reading later.
   *
   * @example
   * ```ts
   * const db = await lancedb.connect("/path/to/db");
   * await db.createTable("docs", data, {
   *   allowExternalBlobOutsideBases: true,
   * });
   * const tbl = await db.openTable("docs", undefined, {
   *   allowExternalBlobOutsideBases: true,
   * });
   * ```
   */
  allowExternalBlobOutsideBases?: boolean;
}

export interface OpenTableOptions {
  /**
   * Open the table scoped to this branch instead of the default branch.
   *
   * Reads and writes on the returned table operate in the branch's context.
   */
  branch?: string;
  /**
   * Open the table pinned to this version, producing a read-only view.
   *
   * Composes with {@link OpenTableOptions.branch}: when both are set, opens
   * that branch at the version; otherwise opens `main` at the version. Call
   * `checkoutLatest` to return to a writable state.
   */
  version?: number;
  /**
   * Configuration for object storage.
   *
   * Options already set on the connection will be inherited by the table,
   * but can be overridden here.
   *
   * The available options are described at https://docs.lancedb.com/storage/
   */
  storageOptions?: Record<string, string>;
  /**
   * Set the size of the index cache to an integer from 0 to 4294967295 entries.
   *
   * @deprecated Use session-level cache configuration instead.
   * Create a Session with custom cache sizes and pass it to the connect() function.
   *
   * The exact meaning of an "entry" will depend on the type of index:
   * - IVF: there is one entry for each IVF partition
   * - BTREE: there is one entry for the entire index
   *
   * This cache applies to the entire opened table, across all indices.
   * Setting this value higher will increase performance on larger datasets
   * at the expense of more RAM. Setting this creates an independent
   * table-scoped cache instead of sharing the connection's `Session`
   * caches; omit it to retain aggregate cache budgeting across tables.
   */
  indexCacheSize?: number;
  /**
   * Explicit external storage prefix grants and independent storage options
   * for shallow clones or multi-base tables.
   *
   * Unlike {@link OpenTableOptions.storageOptions}, each entry applies only
   * to its matching base prefix and never inherits primary table credentials.
   * Not supported for LanceDB Enterprise connections.
   */
  baseStoreParams?: Record<string, Record<string, string>>;
  /**
   * Allow reading unregistered external blob references (`base_id = 0`) and
   * ungranted storage bases from trusted legacy tables.
   *
   * Prefer {@link OpenTableOptions.baseStoreParams} for tables with registered
   * storage bases. Not supported for LanceDB Enterprise connections.
   */
  allowExternalBlobOutsideBases?: boolean;
  /** Lance read parameters for opening the table (Embedded only). */
  readParams?: LanceReadParams;
}

/**
 * @deprecated Use {@link ListingOptions} with {@link Connection.listTables}
 * instead.
 */
export interface TableNamesOptions {
  /**
   * If present, only return names that come lexicographically after the
   * supplied value.
   *
   * This can be combined with limit to implement pagination by setting this to
   * the last table name from the previous page.
   */
  startAfter?: string;
  /** The maximum number of names to return. Omitted returns all names; zero returns none. */
  limit?: number;
}

export interface CreateNamespaceOptions {
  /** Creation mode. */
  mode?: "create" | "exist_ok" | "overwrite";
  /** Properties to set on the new namespace. */
  properties?: Record<string, string>;
}

export interface DropNamespaceOptions {
  /** Whether to skip if the namespace doesn't exist, or fail. */
  mode?: "skip" | "fail";
  /** Refuse to drop if non-empty (restrict) or drop recursively (cascade). */
  behavior?: "restrict" | "cascade";
}

export interface RenameTableOptions {
  /**
   * The namespace path of the table being renamed. Defaults to the root
   * namespace (`[]`) when omitted.
   */
  namespacePath?: string[];
  /**
   * The namespace path to move the table to as part of the rename. When
   * omitted the table stays in `namespacePath`.
   */
  newNamespacePath?: string[];
}

/**
 * Options for cloning a table.
 */
export interface CloneTableOptions {
  /**
   * The namespace path for the target table (defaults to root namespace).
   */
  targetNamespacePath?: string[];
  /**
   * The version of the source table to clone.
   */
  sourceVersion?: number;
  /**
   * The tag of the source table to clone.
   */
  sourceTag?: string;
  /**
   * Whether to perform a shallow clone (true) or deep clone (false).
   * Defaults to true.
   */
  isShallow?: boolean;
  /**
   * Return the existing target table unchanged instead of failing with a
   * duplicate-name error. Defaults to false.
   */
  existOk?: boolean;
}

/**
 * A LanceDB Connection that allows you to open tables and create new ones.
 *
 * Connection could be local against filesystem or remote against a server.
 *
 * A Connection is intended to be a long lived object and may hold open
 * resources such as HTTP connection pools.  This is generally fine and
 * a single connection should be shared if it is going to be used many
 * times. However, if you are finished with a connection, you may call
 * close to eagerly free these resources.  Any call to a Connection
 * method after it has been closed will result in an error.
 *
 * Closing a connection is optional.  Connections will automatically
 * be closed when they are garbage collected.
 *
 * Any created tables are independent and will continue to work even if
 * the underlying connection has been closed.
 * @hideconstructor
 */
export abstract class Connection {
  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return this.display();
  }

  /**
   * Return true if the connection has not been closed
   */
  abstract isOpen(): boolean;

  /**
   * Close the connection, releasing any underlying resources.
   *
   * It is safe to call this method multiple times.
   *
   * Calls that are still running finish normally, and the resources are released
   * after the last of them. Any attempt to use the connection after it is closed
   * will result in an error.
   */
  abstract close(): void;

  /**
   * Return a brief description of the connection
   */
  abstract display(): string;

  /**
   * List all the table names in this database.
   *
   * Tables will be returned in lexicographical order.
   * @param {Partial<TableNamesOptions>} options - options to control the
   * paging / start point (backwards compatibility)
   *
   * @deprecated Use {@link Connection.listTables} instead.
   */
  abstract tableNames(options?: Partial<TableNamesOptions>): Promise<string[]>;
  /**
   * List all the table names in this database.
   *
   * Tables will be returned in lexicographical order.
   * @param {string[]} namespacePath - The namespace path to list tables from (defaults to root namespace)
   * @param {Partial<TableNamesOptions>} options - options to control the
   * paging / start point
   *
   * @deprecated Use {@link Connection.listTables} instead.
   */
  abstract tableNames(
    namespacePath?: string[],
    options?: Partial<TableNamesOptions>,
  ): Promise<string[]>;

  /** Lazily list tables in a namespace, requesting 100 per page by default.
   * @example
   * ```ts
   * for await (const name of conn.listTables([], { pageLimit: 20 })) {
   *   console.log(name);
   * }
   * ```
   */
  abstract listTables(
    namespacePath?: string[],
    options?: ListingOptions,
  ): Listing<string>;

  /**
   * Open a table in the database.
   * @param {string} name - The name of the table
   * @param {string[]} namespacePath - The namespace path of the table (defaults to root namespace)
   * @param {Partial<OpenTableOptions>} options - Additional options
   */
  /**
   * Define a materialized view named `name` over the table `source`.
   *
   * LanceDB Embedded creation and refresh require a source build with the
   * `experimental-functions` Cargo feature, disabled in published packages.
   * LanceDB Enterprise operations do not require this feature.
   *
   * The view is populated before creation returns. Set `withNoData` to create
   * only its definition and empty backing table. The view is a normal table:
   * it can be queried, indexed and searched, and it appears in `tableNames`.
   */
  abstract createMaterializedView(
    name: string,
    source: string,
    options?: {
      select?: MaterializedViewSelect;
      where?: string;
      limit?: number;
      withNoData?: boolean;
      totalCpuMillis?: number;
      totalMemoryBytes?: number;
      totalGpuCount?: number;
      gpuClass?: string;
      gpuCount?: number;
    },
  ): Promise<MaterializedView>;

  /**
   * Open the materialized view named `name`.
   *
   * Rejects a table that exists but is not a materialized view.
   */
  abstract openMaterializedView(name: string): Promise<MaterializedView>;

  /**
   * The names of the materialized views in this database.
   *
   * Iterate lazily with `for await...of`. Local listings inspect table schemas
   * one page at a time. Options control page size and the starting token.
   * See {@link Listing} for pagination state and error behavior.
   */
  abstract listMaterializedViews(options?: ListingOptions): Listing<string>;

  /**
   * Drop the materialized view named `name`.
   *
   * Remote drops wait for the SQL command to remove the catalog binding.
   * Physical cleanup continues in the background.
   *
   * Rejects a table that exists but is not a materialized view.
   */
  abstract dropMaterializedView(
    name: string,
    namespacePath?: string[],
  ): Promise<void>;

  /**
   * Start dropping the materialized view named `name` and return its job.
   * Remote jobs have type `query` and use the SQL query ID as `id`. Waiting
   * confirms catalog removal; physical cleanup continues in the background.
   *
   * Rejects a table that exists but is not a materialized view.
   */
  abstract dropMaterializedViewAsync(
    name: string,
    namespacePath?: string[],
  ): Promise<Job>;

  /**
   * Create a view: a named query the database plans on every read.
   *
   * The query is planned once, at creation, so one that cannot be planned is
   * rejected now rather than at the first read. A view holds no rows, and its
   * readers see its sources as they are at read time.
   *
   * There is no replace: a name already taken is an error, and changing a
   * view is a drop followed by a create.
   */
  abstract createView(
    name: string,
    query: string,
    namespacePath?: string[],
  ): Promise<ViewDescription>;

  /**
   * What this database records about the view named `name`: its defining
   * query and the schema that query resolved to.
   */
  abstract describeView(
    name: string,
    namespacePath?: string[],
  ): Promise<ViewDescription>;

  /**
   * Drop the view named `name` and wait for catalog removal.
   *
   * The tables it reads are untouched: a view holds no rows of its own. Use
   * {@link dropViewAsync} to retain its SQL query job. Completion confirms
   * catalog removal; physical cleanup continues in the background.
   */
  abstract dropView(name: string, namespacePath?: string[]): Promise<void>;

  /**
   * Drop a view and return its SQL query job.
   * The job has type `query` and its ID is the SQL query UUID. Waiting confirms
   * catalog removal; physical cleanup continues in the background.
   */
  abstract dropViewAsync(name: string, namespacePath?: string[]): Promise<Job>;

  /**
   * The names of the views in one namespace.
   *
   * Names only; a definition comes from {@link describeView}.
   * Iterate lazily with `for await...of`. See {@link Listing} for pagination
   * state and error behavior; options control page size and the starting token.
   */
  abstract listViews(
    namespacePath?: string[],
    options?: ListingOptions,
  ): Listing<string>;

  abstract openTable(
    name: string,
    namespacePath?: string[],
    options?: Partial<OpenTableOptions>,
  ): Promise<Table>;

  /**
   * Creates a new Table and initialize it with new data.
   * @param {object} options - The options object.
   * @param {string} options.name - The name of the table.
   * @param {Data} options.data - Non-empty Array of Records to be inserted into the table
   * @param {string[]} namespacePath - The namespace path to create the table in (defaults to root namespace)
   *
   */
  abstract createTable(
    options: {
      name: string;
      data: Data;
    } & Partial<CreateTableOptions>,
    namespacePath?: string[],
  ): Promise<Table>;
  /**
   * Creates a new Table and initialize it with new data.
   * @param {string} name - The name of the table.
   * @param {Record<string, unknown>[] | TableLike} data - Non-empty Array of Records
   * to be inserted into the table
   * @param {Partial<CreateTableOptions>} options - Additional options (backwards compatibility)
   */
  abstract createTable(
    name: string,
    data: Record<string, unknown>[] | TableLike,
    options?: Partial<CreateTableOptions>,
  ): Promise<Table>;
  /**
   * Creates a new Table and initialize it with new data.
   * @param {string} name - The name of the table.
   * @param {Record<string, unknown>[] | TableLike} data - Non-empty Array of Records
   * to be inserted into the table
   * @param {string[]} namespacePath - The namespace path to create the table in (defaults to root namespace)
   * @param {Partial<CreateTableOptions>} options - Additional options
   */
  abstract createTable(
    name: string,
    data: Record<string, unknown>[] | TableLike,
    namespacePath?: string[],
    options?: Partial<CreateTableOptions>,
  ): Promise<Table>;

  /**
   * Creates a new empty Table
   * @param {string} name - The name of the table.
   * @param {Schema} schema - The schema of the table
   * @param {Partial<CreateTableOptions>} options - Additional options (backwards compatibility)
   */
  abstract createEmptyTable(
    name: string,
    schema: import("./arrow").SchemaLike,
    options?: Partial<CreateTableOptions>,
  ): Promise<Table>;
  /**
   * Creates a new empty Table
   * @param {string} name - The name of the table.
   * @param {Schema} schema - The schema of the table
   * @param {string[]} namespacePath - The namespace path to create the table in (defaults to root namespace)
   * @param {Partial<CreateTableOptions>} options - Additional options
   */
  abstract createEmptyTable(
    name: string,
    schema: import("./arrow").SchemaLike,
    namespacePath?: string[],
    options?: Partial<CreateTableOptions>,
  ): Promise<Table>;

  /**
   * Drop an existing table.
   * @param {string} name The name of the table to drop.
   * @param {string[]} namespacePath The namespace path of the table (defaults to root namespace).
   */
  abstract dropTable(name: string, namespacePath?: string[]): Promise<void>;

  /**
   * Start dropping a table and return its cleanup job.
   *
   * The table may become unavailable before its data files are removed. Wait
   * on the returned job to know when cleanup has finished.
   */
  abstract dropTableAsync(name: string, namespacePath?: string[]): Promise<Job>;

  /**
   * Drop all tables in the database.
   * @param {string[]} namespacePath The namespace path to drop tables from (defaults to root namespace).
   */
  abstract dropAllTables(namespacePath?: string[]): Promise<void>;

  /**
   * Describe a namespace, returning its properties.
   *
   * @param {string[]} namespacePath - The namespace path to describe, in
   *   parent → child order, e.g. `["analytics", "sales"]`.
   * @returns {Promise<DescribeNamespaceResponse>} The namespace's properties
   *   (may be undefined if the namespace has none).
   */
  abstract describeNamespace(
    namespacePath: string[],
  ): Promise<DescribeNamespaceResponse>;

  /** Lazily list immediate child namespaces, 100 per page by default. */
  abstract listNamespaces(
    namespacePath?: string[],
    options?: ListingOptions,
  ): Listing<string>;

  /**
   * Create a new namespace at the given path.
   *
   * @param {string[]} namespacePath - The namespace path to create.
   * @param {Partial<CreateNamespaceOptions>} options - Creation `mode`
   *   ("create" | "exist_ok" | "overwrite") and optional `properties`
   *   to attach to the namespace.
   * @returns {Promise<CreateNamespaceResponse>} The properties of the
   *   created namespace and an optional transaction id.
   */
  abstract createNamespace(
    namespacePath: string[],
    options?: Partial<CreateNamespaceOptions>,
  ): Promise<CreateNamespaceResponse>;

  /**
   * Drop a namespace.
   *
   * Use `behavior: "cascade"` to also drop everything contained in the
   * namespace (sub-namespaces and tables). The default `"restrict"`
   * behavior refuses to drop a non-empty namespace.
   *
   * @param {string[]} namespacePath - The namespace path to drop.
   * @param {Partial<DropNamespaceOptions>} options - `mode` ("skip" | "fail"
   *   for missing-namespace handling) and `behavior` ("restrict" | "cascade").
   * @returns {Promise<DropNamespaceResponse>} Any properties returned by
   *   the server and an optional transaction id.
   */
  abstract dropNamespace(
    namespacePath: string[],
    options?: Partial<DropNamespaceOptions>,
  ): Promise<DropNamespaceResponse>;

  /**
   * Clone a table from a source table.
   *
   * A shallow clone creates a new table that shares the underlying data files
   * with the source table but has its own independent manifest. A deep clone
   * copies the data, deletion, index, and managed blob files into an
   * independent table.
   *
   * @param {string} targetTableName - The name of the target table to create.
   * @param {string} sourceUri - The URI of the source table to clone from.
   * @param {CloneTableOptions} options - Clone options.
   */
  abstract cloneTable(
    targetTableName: string,
    sourceUri: string,
    options?: CloneTableOptions,
  ): Promise<Table>;

  /**
   * Rename a table.
   *
   * Supported in LanceDB Enterprise and by namespace backends that implement
   * renaming. Directory namespaces support renaming tables resolved through their
   * manifest, including tables within or across child namespaces. LanceDB Embedded
   * connections and directory-listing root tables reject with a "not supported" error.
   *
   * @param {string} currentName - The current name of the table.
   * @param {string} newName - The new name for the table.
   * @param {RenameTableOptions} options - Optional namespace paths. When
   *   `newNamespacePath` is omitted the table stays in `namespacePath`.
   */
  abstract renameTable(
    currentName: string,
    newName: string,
    options?: RenameTableOptions,
  ): Promise<void>;

  /**
   * Open a server-side job by id, returning a handle with its record already
   * populated. Rejects when the server has no such job, the way
   * {@link Connection.openTable} does for a missing table.
   *
   * The returned {@link Job} answers for its own state, specification,
   * result, failure and event history, so there is no separate
   * connection-level call for any of them.
   *
   * For a column refresh, including one started through SQL, `wait()` resolves
   * to a {@link RefreshColumnJobResult}. Pass that type explicitly: the default
   * `void` hides the row counts.
   *
   * `wait()` rejects if a finished refresh has a missing or malformed result.
   * Callers that only need completion can catch the rejection and check that
   * {@link Job.status} returns `"finished"`.
   *
   * @example
   * ```ts
   * const job = await db.openJob<RefreshColumnJobResult>(jobId);
   * const result = await job.wait();
   * if (result.rowsFailed > 0n) {
   *   console.log(`${result.rowsFailed} rows failed to refresh`);
   * }
   * ```
   */
  abstract openJob<T = void>(jobId: string): Promise<Job<T>>;

  /**
   * Iterate lazily over server-side jobs across the database's tables.
   * Use `for await...of`. Options control page size and the starting token.
   * See {@link Listing} for pagination state and error behavior.
   */
  abstract listJobs(options?: ListingOptions): Listing<JobInfo>;

  /**
   * Request cancellation of a server-side job by id.
   *
   * Resolves to true if the server accepted the cancellation, false if no
   * such job exists. Cancelling an already-terminal job is a no-op success.
   */
  abstract cancelJob(jobId: string): Promise<boolean>;

  /**
   * Pause a server-side job by id.
   *
   * The job's workers drain and it stays parked until resumed. Resolves to
   * "pausing", "already_paused", or "committing" -- a job finalizing its
   * results cannot be parked; retry shortly.
   */
  abstract pauseJob(jobId: string): Promise<string>;

  /**
   * Resume a paused server-side job by id.
   *
   * Its workers pick their work back up from checkpoints. Resolves to
   * "resumed", "still_pausing" -- the pause's worker drain is not confirmed
   * yet; retry shortly -- or "not_paused".
   */
  abstract resumeJob(jobId: string): Promise<string>;
}

/** @hideconstructor */
export class LocalConnection extends Connection {
  inner: LanceDbConnection;

  /** @hidden */
  constructor(inner: LanceDbConnection) {
    super();
    this.inner = bindErrorTranslator(inner);
  }

  isOpen(): boolean {
    return this.inner.isOpen();
  }

  close(): void {
    this.inner = bindErrorTranslator(closeHandle(this.inner));
  }

  display(): string {
    return this.inner.display();
  }

  async tableNames(
    namespacePathOrOptions?: string[] | Partial<TableNamesOptions>,
    options?: Partial<TableNamesOptions>,
  ): Promise<string[]> {
    // Detect if first argument is namespacePath array or options object
    let namespacePath: string[] | undefined;
    let tableNamesOptions: Partial<TableNamesOptions> | undefined;

    if (Array.isArray(namespacePathOrOptions)) {
      // First argument is namespacePath array
      namespacePath = namespacePathOrOptions;
      tableNamesOptions = options;
    } else {
      // First argument is options object (backwards compatibility)
      namespacePath = undefined;
      tableNamesOptions = namespacePathOrOptions ?? options;
    }

    return this.inner.tableNames(
      namespacePath ?? [],
      tableNamesOptions?.startAfter,
      normalizeTableListingLimit(tableNamesOptions?.limit),
    );
  }

  async createMaterializedView(
    name: string,
    source: string,
    options?: {
      select?: MaterializedViewSelect;
      where?: string;
      limit?: number;
      withNoData?: boolean;
      totalCpuMillis?: number;
      totalMemoryBytes?: number;
      totalGpuCount?: number;
      gpuClass?: string;
      gpuCount?: number;
    },
  ): Promise<MaterializedView> {
    validateNonNegativeInteger(options?.limit, "limit");
    for (const [name, value] of [
      ["totalCpuMillis", options?.totalCpuMillis],
      ["totalMemoryBytes", options?.totalMemoryBytes],
      ["totalGpuCount", options?.totalGpuCount],
      ["gpuCount", options?.gpuCount],
    ] as const) {
      validateNonNegativeInteger(value, name);
      if (value === 0 && name !== "totalGpuCount") {
        throw new Error(`${name} must be positive`);
      }
    }
    if (
      options?.totalGpuCount !== undefined &&
      options.totalGpuCount > 4294967295
    ) {
      throw new Error("totalGpuCount exceeds 4294967295");
    }
    if (options?.gpuCount !== undefined && options.gpuCount > 4294967295) {
      throw new Error("gpuCount exceeds 4294967295");
    }
    const innerTable = await this.inner.createMaterializedView(
      name,
      source,
      normalizeSelect(options?.select),
      options?.where,
      options?.limit,
      options?.withNoData ?? false,
      options?.totalCpuMillis,
      options?.totalMemoryBytes,
      options?.totalGpuCount,
      options?.gpuClass,
      options?.gpuCount,
    );
    return new MaterializedView(new LocalTable(innerTable));
  }

  async openMaterializedView(name: string): Promise<MaterializedView> {
    const innerTable = await this.inner.openMaterializedView(name);
    return new MaterializedView(new LocalTable(innerTable));
  }

  listMaterializedViews(options: ListingOptions = {}): Listing<string> {
    const { pageToken, pageLimit } = validateListingOptions(options);
    return new Listing(this.inner.listMaterializedViews(pageToken, pageLimit));
  }

  async dropMaterializedView(
    name: string,
    namespacePath?: string[],
  ): Promise<void> {
    return this.inner.dropMaterializedView(name, namespacePath ?? []);
  }

  async dropMaterializedViewAsync(
    name: string,
    namespacePath?: string[],
  ): Promise<Job> {
    return new Job(
      await this.inner.dropMaterializedViewAsync(name, namespacePath ?? []),
    );
  }

  async createView(
    name: string,
    query: string,
    namespacePath?: string[],
  ): Promise<ViewDescription> {
    return viewDescriptionFromNative(
      await this.inner.createView(name, query, namespacePath ?? []),
    );
  }

  async describeView(
    name: string,
    namespacePath?: string[],
  ): Promise<ViewDescription> {
    return viewDescriptionFromNative(
      await this.inner.describeView(name, namespacePath ?? []),
    );
  }

  async dropView(name: string, namespacePath?: string[]): Promise<void> {
    return this.inner.dropView(name, namespacePath ?? []);
  }

  async dropViewAsync(name: string, namespacePath?: string[]): Promise<Job> {
    return new Job(await this.inner.dropViewAsync(name, namespacePath ?? []));
  }

  listViews(
    namespacePath?: string[],
    options: ListingOptions = {},
  ): Listing<string> {
    const { pageToken, pageLimit } = validateListingOptions(options);
    return new Listing(
      this.inner.listViews(namespacePath ?? [], pageToken, pageLimit),
    );
  }

  listTables(
    namespacePath?: string[],
    options: ListingOptions = {},
  ): Listing<string> {
    const { pageToken, pageLimit } = validateListingOptions(options);
    return new Listing(
      this.inner.listTables(namespacePath ?? [], pageToken, pageLimit),
    );
  }

  async openTable(
    name: string,
    namespacePath?: string[],
    options?: Partial<OpenTableOptions>,
  ): Promise<Table> {
    if (options?.version !== undefined && options.version !== null) {
      validateNonNegativeInteger(options.version, "version");
    }
    const indexCacheSize = options?.indexCacheSize ?? undefined;
    validateU32Integer(indexCacheSize, "indexCacheSize");
    // "main" is the default branch, so treat it as no branch. Pass branch and
    // version into the native OpenTableBuilder so the selected snapshot is
    // resolved on initial load without opening latest main first.
    const branch =
      options?.branch != null && options.branch !== "main"
        ? options.branch
        : undefined;
    const innerTable = await this.inner.openTable(
      name,
      namespacePath ?? [],
      cleanseStorageOptions(options?.storageOptions),
      indexCacheSize,
      cleanseBaseStoreParams(options?.baseStoreParams),
      options?.allowExternalBlobOutsideBases,
      branch,
      options?.version,
      options?.readParams,
    );

    return new LocalTable(innerTable);
  }

  async cloneTable(
    targetTableName: string,
    sourceUri: string,
    options?: CloneTableOptions,
  ): Promise<Table> {
    const targetNamespacePath = options?.targetNamespacePath ?? [];
    const sourceVersion = options?.sourceVersion;
    if (sourceVersion !== undefined && sourceVersion !== null) {
      validateNonNegativeInteger(sourceVersion, "sourceVersion");
    }
    const innerTable = await this.inner.cloneTable(targetTableName, sourceUri, {
      targetNamespacePath,
      sourceVersion: sourceVersion ?? undefined,
      sourceTag: options?.sourceTag ?? undefined,
      isShallow: options?.isShallow ?? true,
      existOk: options?.existOk ?? undefined,
    });

    return new LocalTable(innerTable);
  }

  private getStorageOptions(
    options?: Partial<CreateTableOptions>,
  ): Record<string, string> | undefined {
    let storageOptions = options?.storageOptions;
    if (options?.dataStorageVersion !== undefined) {
      storageOptions = {
        ...storageOptions,
        newTableDataStorageVersion: options.dataStorageVersion,
      };
    }

    if (options?.enableV2ManifestPaths !== undefined) {
      storageOptions = {
        ...storageOptions,
        newTableEnableV2ManifestPaths: options.enableV2ManifestPaths
          ? "true"
          : "false",
      };
    }

    return cleanseStorageOptions(storageOptions);
  }

  async createTable(
    nameOrOptions:
      | string
      | ({ name: string; data: Data } & Partial<CreateTableOptions>),
    dataOrNamespacePath?: Record<string, unknown>[] | TableLike | string[],
    namespacePathOrOptions?: string[] | Partial<CreateTableOptions>,
    options?: Partial<CreateTableOptions>,
  ): Promise<Table> {
    if (typeof nameOrOptions !== "string" && "name" in nameOrOptions) {
      // First overload: createTable(options, namespacePath?)
      const { name, data, ...createOptions } = nameOrOptions;
      const namespacePath = dataOrNamespacePath as string[] | undefined;
      return this._createTableImpl(name, data, namespacePath, createOptions);
    }

    // Second overload: createTable(name, data, namespacePath?, options?)
    const name = nameOrOptions;
    const data = dataOrNamespacePath as Record<string, unknown>[] | TableLike;

    // Detect if third argument is namespacePath array or options object
    let namespacePath: string[] | undefined;
    let createOptions: Partial<CreateTableOptions> | undefined;

    if (Array.isArray(namespacePathOrOptions)) {
      // Third argument is namespacePath array
      namespacePath = namespacePathOrOptions;
      createOptions = options;
    } else {
      // Third argument is options object (backwards compatibility)
      namespacePath = undefined;
      createOptions = namespacePathOrOptions ?? options;
    }

    return this._createTableImpl(name, data, namespacePath, createOptions);
  }

  private async _createTableImpl(
    name: string,
    data: Data,
    namespacePath?: string[],
    options?: Partial<CreateTableOptions>,
  ): Promise<Table> {
    if (data === undefined) {
      throw new Error("data is required");
    }
    const innerTable = await withHandle(this.inner, async (inner) => {
      const { buf, mode } = await parseTableData(data, options);
      return inner.createTable(
        name,
        buf,
        mode,
        namespacePath ?? [],
        this.getStorageOptions(options),
        options?.writeParams,
        options?.allowExternalBlobOutsideBases,
      );
    });

    return new LocalTable(innerTable);
  }

  async createEmptyTable(
    name: string,
    schema: import("./arrow").SchemaLike,
    namespacePathOrOptions?: string[] | Partial<CreateTableOptions>,
    options?: Partial<CreateTableOptions>,
  ): Promise<Table> {
    // Detect if third argument is namespacePath array or options object
    let namespacePath: string[] | undefined;
    let createOptions: Partial<CreateTableOptions> | undefined;

    if (Array.isArray(namespacePathOrOptions)) {
      // Third argument is namespacePath array
      namespacePath = namespacePathOrOptions;
      createOptions = options;
    } else {
      // Third argument is options object (backwards compatibility)
      namespacePath = undefined;
      createOptions = namespacePathOrOptions ?? options;
    }

    if (createOptions?.allowExternalBlobOutsideBases) {
      throw new Error(
        "allowExternalBlobOutsideBases is only supported when creating a table with data",
      );
    }

    let mode: string = createOptions?.mode ?? "create";
    const existOk = createOptions?.existOk ?? false;

    if (mode === "create" && existOk) {
      mode = "exist_ok";
    }
    let metadata: Map<string, string> | undefined = undefined;
    if (createOptions?.embeddingFunction !== undefined) {
      const embeddingFunction = createOptions.embeddingFunction;
      const registry = getRegistry();
      metadata = registry.getTableMetadata([embeddingFunction]);
    }

    const storageOptions = this.getStorageOptions(createOptions);
    const table = makeEmptyTable(schema, metadata);
    const innerTable = await withHandle(this.inner, async (inner) =>
      inner.createEmptyTable(
        name,
        await fromTableToBuffer(table),
        mode,
        namespacePath ?? [],
        storageOptions,
        createOptions?.writeParams,
      ),
    );
    return new LocalTable(innerTable);
  }

  async dropTable(name: string, namespacePath?: string[]): Promise<void> {
    return this.inner.dropTable(name, namespacePath ?? []);
  }

  async dropTableAsync(name: string, namespacePath?: string[]): Promise<Job> {
    return new Job(await this.inner.dropTableAsync(name, namespacePath ?? []));
  }

  async dropAllTables(namespacePath?: string[]): Promise<void> {
    return this.inner.dropAllTables(namespacePath ?? []);
  }

  describeNamespace(
    namespacePath: string[],
  ): Promise<DescribeNamespaceResponse> {
    return this.inner.describeNamespace(namespacePath);
  }

  listNamespaces(
    namespacePath?: string[],
    options: ListingOptions = {},
  ): Listing<string> {
    const { pageToken, pageLimit } = validateListingOptions(options);
    return new Listing(
      this.inner.listNamespaces(namespacePath ?? [], pageToken, pageLimit),
    );
  }

  createNamespace(
    namespacePath: string[],
    options?: Partial<CreateNamespaceOptions>,
  ): Promise<CreateNamespaceResponse> {
    return this.inner.createNamespace(
      namespacePath,
      options?.mode,
      options?.properties,
    );
  }

  dropNamespace(
    namespacePath: string[],
    options?: Partial<DropNamespaceOptions>,
  ): Promise<DropNamespaceResponse> {
    return this.inner.dropNamespace(
      namespacePath,
      options?.mode,
      options?.behavior,
    );
  }

  async renameTable(
    currentName: string,
    newName: string,
    options?: RenameTableOptions,
  ): Promise<void> {
    return this.inner.renameTable(
      currentName,
      newName,
      options?.namespacePath ?? [],
      options?.newNamespacePath,
    );
  }

  async openJob<T = void>(jobId: string): Promise<Job<T>> {
    return new Job<T>(await this.inner.openJob(jobId));
  }

  listJobs(options: ListingOptions = {}): Listing<JobInfo> {
    const { pageToken, pageLimit } = validateListingOptions(options);
    return new Listing(this.inner.listJobs(pageToken, pageLimit));
  }

  async cancelJob(jobId: string): Promise<boolean> {
    return this.inner.cancelJob(jobId);
  }

  async pauseJob(jobId: string): Promise<string> {
    return this.inner.pauseJob(jobId);
  }

  async resumeJob(jobId: string): Promise<string> {
    return this.inner.resumeJob(jobId);
  }
}

function normalizeTableListingLimit(limit?: number): number | undefined {
  validateNonNegativeInteger(limit, "limit");
  // The native binding takes u32: larger JS numbers otherwise wrap to zero or
  // a smaller page size. A listing limit is an upper bound, so saturate it.
  return limit === undefined ? undefined : Math.min(limit, 0xffffffff);
}

/**
 * Takes storage options and makes all the keys snake case.
 */
export function cleanseStorageOptions(
  options?: Record<string, string>,
): Record<string, string> | undefined {
  if (options === undefined) {
    return undefined;
  }
  const result: Record<string, string> = {};
  for (const [key, value] of Object.entries(options)) {
    if (value !== undefined) {
      const newKey = camelToSnakeCase(key);
      result[newKey] = value;
    }
  }
  return result;
}

function cleanseBaseStoreParams(
  baseStoreParams?: Record<string, Record<string, string>>,
): Record<string, Record<string, string>> | undefined {
  if (baseStoreParams === undefined) {
    return undefined;
  }
  const result: Record<string, Record<string, string>> = {};
  for (const [prefix, options] of Object.entries(baseStoreParams)) {
    if (options !== undefined) {
      result[prefix] = cleanseStorageOptions(options) ?? {};
    }
  }
  return result;
}

/**
 * Convert a string to snake case. It might already be snake case, in which case it is
 * returned unchanged.
 */
function camelToSnakeCase(camel: string): string {
  if (camel.includes("_")) {
    // Assume if there is at least one underscore, it is already snake case
    return camel;
  }
  if (camel.toLocaleUpperCase() === camel) {
    // Assume if the string is all uppercase, it is already snake case
    return camel;
  }

  let result = camel.replace(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);
  if (result.startsWith("_")) {
    result = result.slice(1);
  }
  return result;
}

async function parseTableData(
  data: Record<string, unknown>[] | TableLike,
  options?: Partial<CreateTableOptions>,
) {
  let mode: string = options?.mode ?? "create";
  const existOk = options?.existOk ?? false;

  if (mode === "create" && existOk) {
    mode = "exist_ok";
  }

  let schema = options?.schema ? sanitizeSchema(options.schema) : undefined;
  const arrow = isArrowTable(data) ? sanitizeTable(data) : undefined;
  let records = arrow === undefined ? (data as Record<string, unknown>[]) : [];
  const metadata = schema?.metadata.get("embedding_functions");
  let embeddingCache: TableEmbeddingFunctionCache | undefined;
  if (
    schema &&
    metadata !== undefined &&
    (arrow?.numRows ?? records.length) > 0
  ) {
    const fields = [...schema.fields];
    for (const entry of parseEmbeddingMetadata(metadata)) {
      const { vectorColumn } = entry;
      if (fields.some((field) => field.name === vectorColumn)) {
        continue;
      }
      embeddingCache ??= new TableEmbeddingFunctionCache();
      const fn = await embeddingCache.resolve(entry);
      if (fn instanceof UntrustedEmbeddingFunction) {
        throw untrustedEmbeddingConfigError(fn);
      }
      const supplied = arrow?.getChild(vectorColumn);
      const dims =
        fn.ndims() ??
        (isFixedSizeList(supplied?.type)
          ? supplied.type.listSize
          : firstListLength(
              supplied ?? records.map((row) => row[vectorColumn]),
            ));
      if (dims === undefined) {
        throw new TypeError(
          `Cannot infer the dimensions of embedding column '${vectorColumn}'. Declare it with vectorField({ dims }) in LanceSchema.`,
        );
      }
      const [type] = fn.vectorField({ dims });
      fields.push(new Field(vectorColumn, type, true));
    }
    if (embeddingCache) {
      schema = new Schema(fields, schema.metadata);
    }
  }
  let table: ArrowTable;
  if (arrow !== undefined) {
    table = arrow;
    if (schema?.metadata?.has("embedding_functions")) {
      const names = new Set(schema.fields.map((field) => field.name));
      const unknown = table.schema.fields.find(({ name }) => !names.has(name));
      if (unknown !== undefined) {
        throw new Error(`Found field not in schema: ${unknown.name}`);
      }
    }
  } else {
    if (schema !== undefined) {
      records = ensureNestedFieldsExist(records, schema);
    }
    records = await resolveBlobInputs(records, schema);
    table = makeArrowTable(records, { ...options, schema });
  }
  const buf = await fromTableToBuffer(
    table,
    options?.embeddingFunction,
    schema,
    embeddingCache,
  );
  return { buf, mode };
}

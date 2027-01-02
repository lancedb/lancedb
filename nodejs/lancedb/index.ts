// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import "./errors_install";

import {
  type Connection,
  LocalConnection,
  cleanseStorageOptions,
} from "./connection";
import { InvalidInputError, materializeLanceError } from "./errors";
import { validateU32Integer } from "./materialized_view";

import {
  type ConnectNamespaceOptions,
  type ConnectionOptions,
  Connection as LanceDbConnection,
  JsHeaderProvider as NativeJsHeaderProvider,
  Session,
  tokenize as nativeTokenize,
} from "./native.js";

import { type HeaderProvider, resolveHeaders } from "./header";
import type { BaseTokenizer } from "./indices";
import type { FtsToken } from "./table";

// Re-export native header provider for use with connectWithHeaderProvider
export {
  MaterializedView,
  MaterializedViewDefinition,
  MaterializedViewSelect,
} from "./materialized_view";
export { ViewDescription } from "./view";
export { JsHeaderProvider as NativeJsHeaderProvider } from "./native.js";

// OpenTelemetry metrics bridge. Only the high-level entry point is public; the
// underlying recorder/catalog/snapshot functions remain internal plumbing that
// `otel.ts` consumes from the native module.
export { instrumentLanceDbMetrics } from "./otel";

export {
  AddColumnsSql,
  ConnectionOptions,
  ConnectNamespaceOptions,
  IndexStatistics,
  IndexConfig,
  ClientConfig,
  TimeoutConfig,
  RetryConfig,
  TlsConfig,
  OptimizeStats,
  CompactionStats,
  RemovalStats,
  TableStatistics,
  FragmentStatistics,
  FragmentSummaryStats,
  Tags,
  TagContents,
  MergeResult,
  AddResult,
  AddColumnsResult,
  RefreshColumnOptions,
  FunctionRefreshPlanningConfig,
  FunctionRefreshPodResources,
  FunctionRetryPolicy,
  RefreshColumnResult,
  FunctionErrors,
  FunctionErrorsOptions,
  FunctionErrorGroup,
  FunctionErrorRecord,
  FunctionErrorFragment,
  FunctionProvenance,
  FunctionProvenanceOptions,
  FunctionQuarantineOptions,
  FunctionValueProvenance,
  RefreshMaterializedViewResult,
  AlterColumnsResult,
  UpdateFieldMetadataResult,
  DeleteResult,
  DropColumnsResult,
  UpdateResult,
  SplitCalculatedOptions,
  SplitRandomOptions,
  SplitHashOptions,
  SplitSequentialOptions,
  ShuffleOptions,
  OAuthConfig as NativeOAuthConfig,
} from "./native.js";

export { BranchContents, ListedBranchContents } from "./table";

export {
  makeArrowTable,
  makeJsonField,
  MakeArrowTableOptions,
  Data,
  VectorColumnOptions,
} from "./arrow";

export { blob, isBlobField, BlobFile } from "./blob";
export type { BlobDescriptor, BlobDescriptorSource } from "./blob";
export type {
  BlobData,
  BlobInput,
  BlobOptions,
  BlobRange,
  BlobRangeRequest,
  BlobReadOptions,
  BlobUri,
} from "./blob";

export {
  Connection,
  CreateTableOptions,
  TableNamesOptions,
  OpenTableOptions,
  CreateNamespaceOptions,
  DropNamespaceOptions,
  CreateNamespaceResponse,
  DropNamespaceResponse,
  DescribeNamespaceResponse,
  RenameTableOptions,
  CloneTableOptions,
} from "./connection";
export { LanceReadParams, LanceWriteParams } from "./connection_params";

export type {
  FunctionErrorRowsOptions,
  FunctionFailedRow,
  FunctionRecompute,
  RefreshColumnJobResult,
  RetryFailedOptions,
  UpgradeColumnOptions,
} from "./function_recovery";

export { JobFailureInfo, JobInfo, Session } from "./native.js";

export {
  Job,
  JobEventsOptions,
} from "./job";
export type {
  JobProgress,
  JobProgressCallback,
  JobState,
  JobWaitOptions,
} from "./job";
export type {
  FunctionProfile,
  FunctionProfileKind,
  FunctionProfileOptions,
  FunctionProfileStatus,
  FunctionProfileWaitOptions,
} from "./profiling";

export {
  QueryPage,
  QueryResult,
  QueryMetadata,
  TotalHits,
  MetadataPendingError,
  MetadataCancelledError,
} from "./query_result";

export {
  AutoQuery,
  ExecutableQuery,
  Query,
  QueryBase,
  VectorQuery,
  TakeQuery,
  AnalyzePlanDistributedMetrics,
  BlobMode,
  QueryExecutionOptions,
  ColumnOrdering,
  FullTextSearchOptions,
  RecordBatchIterator,
  FullTextQuery,
  MatchQuery,
  PhraseQuery,
  BoostQuery,
  MultiMatchQuery,
  BooleanQuery,
  FullTextQueryType,
  Operator,
  Occur,
} from "./query";

export {
  Index,
  IndexBuildProgressEvent,
  IndexOptions,
  IvfPqOptions,
  IvfRqOptions,
  IvfSqOptions,
  IvfFlatOptions,
  HnswPqOptions,
  HnswSqOptions,
  BloomFilterOptions,
  FtsOptions,
  type DocumentGranularity,
  RTreeOptions,
  BaseTokenizer,
} from "./indices";

export type { BasePath } from "./table";
export {
  Table,
  StagedWrite,
  TableDelta,
  TableDeltaReader,
  TableDeltaTransaction,
  VersionTransaction,
  DeltaVersion,
  FunctionColumnAutoRefreshStatus,
  FunctionColumnLastRefreshJob,
  FunctionColumnStatus,
  FunctionColumnVersionStatus,
  Branches,
  CreateBranchOptions,
  BranchColumnSummary,
  BranchColumnChange,
  BranchIndexSummary,
  BranchRowCountSummary,
  CherryPickError,
  BranchDiff,
  CherryPickPreview,
  CherryPickResult,
  AddDataOptions,
  UpdateOptions,
  OptimizeOptions,
  CompactionOptions,
  PrewarmDataOptions,
  OptimizeIndicesOptions,
  CountRowsOptions,
  Version,
  WriteProgress,
  FtsToken,
  TokenizeTableOptions,
  RTEWriteSpec,
  RTEStats,
  TableShardStats,
  SsTableStats,
  MemtableStats,
  ColumnAlteration,
  FieldMetadataUpdate,
} from "./table";

export {
  HeaderProvider,
  StaticHeaderProvider,
  OAuthHeaderProvider,
  TokenResponse,
} from "./header";

export {
  ClientAuthMethod,
  OAuthConfig,
  OAuthFlowType,
  OAuthSession,
  SessionLogout,
  SessionStatus,
  TokenCacheOptions,
} from "./oauth";

export { MergeInsertBuilder, WriteExecutionOptions } from "./merge";

export * as embedding from "./embedding";
export { permutationBuilder, PermutationBuilder } from "./permutation";
export {
  PermutationReader,
  type PermutationReaderOptions,
} from "./permutation_reader";
export { Scannable, ScannableOptions } from "./scannable";
export * as rerankers from "./rerankers";
export {
  SchemaLike,
  TableLike,
  DataTypeLike,
  FieldLike,
  RecordBatchLike,
  DataLike,
  IntoVector,
  MultiVector,
} from "./arrow";
export {
  ColumnAlreadyExistsError,
  ColumnNotFoundError,
  CreateDirError,
  DatabaseAlreadyExistsError,
  DatabaseNotFoundError,
  EmbeddingFunctionNotFoundError,
  ExternalError,
  FieldNotFoundError,
  HttpError,
  IndexNotFoundError,
  InvalidExpressionError,
  InvalidInputError,
  InvalidTableNameError,
  JobCancelledError,
  JobFailedError,
  JobNotFoundError,
  LanceArrowError,
  LanceError,
  LanceFormatError,
  LanceRuntimeError,
  NotAComputedColumnError,
  NotAMaterializedViewError,
  NotSupportedError,
  UnsupportedMetadataError,
  ObjectStoreError,
  OtherError,
  PaginationError,
  RetryError,
  SchemaError,
  SqlError,
  TableAlreadyExistsError,
  TableCorruptedError,
  TableNotFoundError,
  TimeoutError,
  isAlreadyExistsError,
  isLanceError,
} from "./errors";
export type { LanceErrorOptions, PaginationErrorCode } from "./errors";
export { IntoSql, packBits } from "./util";
export { Expr, col, lit, litBool, litInt, func } from "./expr";
export type { ExprLike } from "./expr";

/**
 * Options for tokenizing a full-text search query without a table index.
 */
export interface TokenizeOptions {
  /**
   * The tokenizer to use. The default is "simple".
   */
  baseTokenizer?: BaseTokenizer;

  /** Language for stemming and stop words. */
  language?: string;

  /** Maximum token length; tokens longer than this are ignored. */
  maxTokenLength?: number;

  /** Whether to lowercase tokens. */
  lowercase?: boolean;

  /** Whether to stem tokens. */
  stem?: boolean;

  /** Whether to remove stop words. */
  removeStopWords?: boolean;

  /**
   * Custom stop words that replace the built-in list for `language`.
   *
   * This option only affects tokenization when `removeStopWords` is true.
   *
   * `undefined` keeps the built-in language list. An empty array explicitly
   * replaces it with no stop words.
   */
  customStopWords?: string[];

  /** Whether to fold ASCII characters. */
  asciiFolding?: boolean;

  /** N-gram minimum length. */
  ngramMinLength?: number;

  /** N-gram maximum length. */
  ngramMaxLength?: number;

  /** Whether to only emit token prefixes for the n-gram tokenizer. */
  prefixOnly?: boolean;

  /**
   * The analyzer family to use. See {@link FtsOptions.analyzer}.
   */
  analyzer?: "text" | "code";

  /** Split code identifiers into subwords. See {@link FtsOptions.splitIdentifiers}. */
  splitIdentifiers?: boolean;

  /** Split identifier subwords at letter and number boundaries. */
  splitOnNumerics?: boolean;

  /** Also emit the complete identifier next to its subwords. */
  preserveOriginal?: boolean;

  /** Emit code operators such as `::`, `->` and `!=`. */
  indexOperators?: boolean;
}

/**
 * Tokenize a full-text search query using an explicit tokenizer.
 *
 * This does not require a table or FTS index. The tokenizer options match
 * {@link Index.fts}.
 */
export async function tokenize(
  query: string,
  options?: Partial<TokenizeOptions>,
): Promise<FtsToken[]> {
  validateU32Integer(options?.maxTokenLength, "maxTokenLength");
  validateU32Integer(options?.ngramMinLength, "ngramMinLength");
  validateU32Integer(options?.ngramMaxLength, "ngramMaxLength");
  return await nativeTokenize(
    query,
    options?.baseTokenizer,
    options?.language,
    options?.maxTokenLength,
    options?.lowercase,
    options?.stem,
    options?.removeStopWords,
    options?.customStopWords,
    options?.asciiFolding,
    options?.ngramMinLength,
    options?.ngramMaxLength,
    options?.prefixOnly,
    options?.analyzer,
    options?.splitIdentifiers,
    options?.splitOnNumerics,
    options?.preserveOriginal,
    options?.indexOperators,
  );
}

/**
 * Connect to a LanceDB instance at the given URI.
 *
 * Accepted formats:
 *
 * - `/path/to/database` - database on the local file system
 * - `s3://bucket/path/to/database` or `gs://bucket/path/to/database` - database on cloud storage
 * - `az://container/path/to/database` - database on Azure Blob Storage. Set the storage account
 *   with the `azure_storage_account_name` storage option or the `AZURE_STORAGE_ACCOUNT_NAME`
 *   environment variable.
 * - `db://host:port` - LanceDB Enterprise or LanceDB Cloud (legacy) database
 * @param {string} uri - The uri of the database. If the database uri starts
 * with `db://` then it connects to LanceDB Enterprise or LanceDB Cloud (legacy).
 * @see {@link ConnectionOptions} for more details on the URI format.
 * @param  options - The options to use when connecting to the database
 * @example
 * ```ts
 * const conn = await connect("/path/to/database");
 * ```
 * @example
 * ```ts
 * const conn = await connect(
 *   "s3://bucket/path/to/database",
 *   {storageOptions: {timeout: "60s"}
 * });
 * ```
 * @example
 * Using with a header provider for per-request authentication:
 * ```ts
 * const provider = new StaticHeaderProvider({
 *   "X-API-Key": "my-key"
 * });
 * const conn = await connectWithHeaderProvider(
 *   "db://host:port",
 *   options,
 *   provider
 * );
 * ```
 */
export async function connect(
  uri: string,
  options?: Partial<ConnectionOptions>,
  session?: Session,
  headerProvider?:
    | HeaderProvider
    | (() => Record<string, string>)
    | (() => Promise<Record<string, string>>),
): Promise<Connection>;
export async function connect(
  uri: string,
  session: Session,
  headerProvider?:
    | HeaderProvider
    | (() => Record<string, string>)
    | (() => Promise<Record<string, string>>),
): Promise<Connection>;
/**
 * Connect to a LanceDB instance at the given URI.
 *
 * Accepted formats:
 *
 * - `/path/to/database` - database on the local file system
 * - `s3://bucket/path/to/database` or `gs://bucket/path/to/database` - database on cloud storage
 * - `az://container/path/to/database` - database on Azure Blob Storage. Set the storage account
 *   with the `azure_storage_account_name` storage option or the `AZURE_STORAGE_ACCOUNT_NAME`
 *   environment variable.
 * - `db://host:port` - LanceDB Enterprise or LanceDB Cloud (legacy) database
 * @param  options - The options to use when connecting to the database
 * @see {@link ConnectionOptions} for more details on the URI format.
 * @example
 * ```ts
 * const conn = await connect({
 *   uri: "/path/to/database",
 *   storageOptions: {timeout: "60s"}
 * });
 * ```
 *
 * @example
 * ```ts
 * const session = Session.default();
 * const conn = await connect({
 *   uri: "/path/to/database",
 *   session: session
 * });
 * ```
 */
export async function connect(
  options: Partial<ConnectionOptions> & { uri: string },
): Promise<Connection>;
export async function connect(
  uriOrOptions: string | (Partial<ConnectionOptions> & { uri: string }),
  optionsOrSession?: Partial<ConnectionOptions> | Session,
  sessionOrHeaderProvider?:
    | Session
    | HeaderProvider
    | (() => Record<string, string>)
    | (() => Promise<Record<string, string>>),
  headerProvider?:
    | HeaderProvider
    | (() => Record<string, string>)
    | (() => Promise<Record<string, string>>),
): Promise<Connection> {
  let uri: string | undefined;
  let finalOptions: Partial<ConnectionOptions> = {};
  let finalSession: Session | undefined;
  let finalHeaderProvider:
    | HeaderProvider
    | (() => Record<string, string>)
    | (() => Promise<Record<string, string>>)
    | undefined;

  if (typeof uriOrOptions !== "string") {
    // First overload: connect(options)
    const { uri: uri_, ...opts } = uriOrOptions;
    uri = uri_;
    finalOptions = opts;
  } else {
    // Second overload: connect(uri, options?, session?, headerProvider?)
    uri = uriOrOptions;

    // Handle optionsOrSession parameter
    if (optionsOrSession instanceof Session) {
      // Second param is session, so no options provided
      finalOptions = {};
      finalSession = optionsOrSession;
    } else {
      // Second param is options
      finalOptions = (optionsOrSession as Partial<ConnectionOptions>) || {};
    }

    // Handle sessionOrHeaderProvider parameter
    if (
      sessionOrHeaderProvider &&
      (typeof sessionOrHeaderProvider === "function" ||
        "getHeaders" in sessionOrHeaderProvider)
    ) {
      // Third param is header provider
      finalHeaderProvider = sessionOrHeaderProvider as
        | HeaderProvider
        | (() => Record<string, string>)
        | (() => Promise<Record<string, string>>);
    } else {
      // Third param is session, header provider is fourth param
      if (sessionOrHeaderProvider !== undefined) {
        finalSession = sessionOrHeaderProvider as Session;
      }
      finalHeaderProvider = headerProvider;
    }
  }

  if (!uri) {
    throw new Error("uri is required");
  }

  const storageOptions = cleanseStorageOptions(finalOptions.storageOptions);
  const session = finalSession ?? finalOptions.session;
  finalOptions = {
    ...finalOptions,
    ...(session !== undefined ? { session } : {}),
    storageOptions,
  };

  // Create native header provider if one was provided
  let nativeProvider: NativeJsHeaderProvider | undefined;
  if (finalHeaderProvider) {
    if (typeof finalHeaderProvider === "function") {
      nativeProvider = new NativeJsHeaderProvider(async () =>
        finalHeaderProvider(),
      );
    } else if (
      finalHeaderProvider &&
      typeof finalHeaderProvider.getHeaders === "function"
    ) {
      nativeProvider = new NativeJsHeaderProvider(async () =>
        resolveHeaders(finalHeaderProvider),
      );
    }
  }

  // Keep the await in a direct try/catch rather than a closure so V8 does not
  // promote `nativeProvider` into the shared lexical context held by
  // `NativeJsHeaderProvider`'s ThreadsafeFunction callback (which would form
  // an uncollectable GC cycle and keep the Node event loop alive).
  let nativeConn: LanceDbConnection;
  try {
    nativeConn = await LanceDbConnection.new(uri, finalOptions, nativeProvider);
  } catch (error) {
    throw materializeLanceError(error);
  }
  return new LocalConnection(nativeConn);
}

/**
 * Configuration for the built-in directory namespace (`"dir"`).
 *
 * The directory namespace stores tables under a single root path (local
 * filesystem or object storage URI). See
 * {@link https://docs.lancedb.com/namespaces} for the documented surface;
 * less-common knobs live under {@link DirNamespaceConfig.extraProperties}.
 */
export interface DirNamespaceConfig {
  /** Root path or URI containing the LanceDB tables. */
  root: string;
  /**
   * Whether to maintain a namespace manifest at the root. Required for
   * child namespaces. Defaults to true on the impl side.
   */
  manifestEnabled?: boolean;
  /**
   * Additional raw properties passed verbatim to the namespace
   * implementation (e.g. `storage.*`, `credential_vendor.*`). Typed
   * fields above take precedence on key collision.
   */
  extraProperties?: Record<string, string>;
}

/**
 * Configuration for the built-in REST namespace (`"rest"`).
 *
 * The REST namespace talks to a remote catalog server over HTTP. See
 * {@link https://docs.lancedb.com/namespaces} for the documented surface;
 * less-common knobs (TLS, metrics) live under
 * {@link RestNamespaceConfig.extraProperties}.
 */
export interface RestNamespaceConfig {
  /** Catalog endpoint URL. */
  uri: string;
  /**
   * HTTP headers forwarded with each request. Keys are passed through
   * as-is (e.g. `"x-api-key"`, `"Authorization"`).
   */
  headers?: Record<string, string>;
  /**
   * Additional raw properties passed verbatim to the namespace
   * implementation (e.g. `tls.*`, `ops_metrics_enabled`, `delimiter`).
   * Typed fields above take precedence on key collision.
   */
  extraProperties?: Record<string, string>;
}

function dirConfigToProperties(
  config: DirNamespaceConfig,
): Record<string, string> {
  // Spread the whole input so that unknown keys (e.g. a raw `manifest_enabled`
  // passed via the dynamic-impl path) flow through instead of being dropped.
  // Typed transformations layer on top.
  const { manifestEnabled, extraProperties, ...rest } = config;
  const properties: Record<string, string> = {
    ...(extraProperties ?? {}),
    ...(rest as Record<string, string>),
  };
  if (manifestEnabled !== undefined) {
    properties.manifest_enabled = String(manifestEnabled);
  }
  return properties;
}

function restConfigToProperties(
  config: RestNamespaceConfig,
): Record<string, string> {
  const { headers, extraProperties, ...rest } = config;
  const properties: Record<string, string> = {
    ...(extraProperties ?? {}),
    ...(rest as Record<string, string>),
  };
  if (headers) {
    for (const [name, value] of Object.entries(headers)) {
      properties[`headers.${name}`] = value;
    }
  }
  return properties;
}

/**
 * Connect to a LanceDB database through a namespace.
 *
 * Unlike {@link connect}, which routes by URI scheme (local path vs.
 * `db://`), `connectNamespace` always returns a namespace-backed
 * connection. The `implName` selects the namespace implementation:
 *
 * - `"dir"` — directory namespace, configured with {@link DirNamespaceConfig}.
 * - `"rest"` — remote REST catalog, configured with {@link RestNamespaceConfig}.
 * - Any other string — full module path for a custom implementation,
 *   configured with a free-form string-keyed `properties` map.
 *
 * @example Typed dir namespace
 * ```ts
 * const db = await connectNamespace("dir", { root: "/path/to/db" });
 * await db.createTable("users", [{ id: 1 }]);
 * ```
 *
 * @example Typed REST namespace with auth headers
 * ```ts
 * const db = await connectNamespace("rest", {
 *   uri: "https://catalog.example.com",
 *   headers: { "x-api-key": process.env.CATALOG_KEY ?? "" },
 * });
 * ```
 *
 * @example Custom implementation with raw properties
 * ```ts
 * const db = await connectNamespace("my.custom.Namespace", {
 *   endpoint: "...",
 * });
 * ```
 */
export function connectNamespace(
  implName: "dir",
  config: DirNamespaceConfig,
  options?: Partial<ConnectNamespaceOptions>,
): Promise<Connection>;
/**
 * Connect through the built-in REST namespace.
 *
 * Configured with {@link RestNamespaceConfig}. See the function-level
 * documentation above for the full surface, examples, and how this
 * relates to {@link connect}.
 *
 * @example
 * ```ts
 * const db = await connectNamespace(
 *   "rest",
 *   {
 *     uri: "https://catalog.example.com",
 *     headers: { "x-api-key": process.env.CATALOG_KEY ?? "" },
 *   },
 *   { pushdownOperations: ["InsertIntoTable", "MergeInsertIntoTable"] },
 * );
 * ```
 */
export function connectNamespace(
  implName: "rest",
  config: RestNamespaceConfig,
  options?: Partial<ConnectNamespaceOptions>,
): Promise<Connection>;
/**
 * Connect through a custom namespace implementation by full module path,
 * configured with a free-form string-keyed `properties` map. Use the
 * typed overloads above for the built-in `"dir"` and `"rest"` impls.
 *
 * See the function-level documentation above for examples and how this
 * relates to {@link connect}.
 *
 * @example
 * ```ts
 * const db = await connectNamespace("my.custom.Namespace", {
 *   endpoint: "...",
 * });
 * ```
 */
export function connectNamespace(
  implName: string,
  properties: Record<string, string>,
  options?: Partial<ConnectNamespaceOptions>,
): Promise<Connection>;
export async function connectNamespace(
  implName: string,
  configOrProperties:
    | DirNamespaceConfig
    | RestNamespaceConfig
    | Record<string, string>,
  options?: Partial<ConnectNamespaceOptions>,
): Promise<Connection> {
  let properties: Record<string, string>;
  if (implName === "dir") {
    properties = dirConfigToProperties(
      configOrProperties as DirNamespaceConfig,
    );
  } else if (implName === "rest") {
    properties = restConfigToProperties(
      configOrProperties as RestNamespaceConfig,
    );
  } else {
    properties = configOrProperties as Record<string, string>;
  }

  const finalOptions: ConnectNamespaceOptions = {
    ...options,
    storageOptions: cleanseStorageOptions(options?.storageOptions),
  };

  const names = finalOptions.pushdownOperations;
  if (names !== undefined) {
    const input: unknown = names;
    if (!Array.isArray(input)) {
      throw new InvalidInputError(
        "pushdownOperations must be an array of strings",
      );
    }
    const copy: NonNullable<
      ConnectNamespaceOptions["pushdownOperations"]
    >[number][] = [];
    const length = names.length;
    for (let i = 0; i < length; i++) {
      const name = Object.hasOwn(names, i) ? names[i] : undefined;
      if (typeof name !== "string") {
        throw new InvalidInputError(
          `pushdownOperations[${i}] must be a string`,
        );
      }
      copy.push(name);
    }
    finalOptions.pushdownOperations = copy;
  }

  let nativeConn: LanceDbConnection;
  try {
    nativeConn = await LanceDbConnection.newWithNamespace(
      implName,
      properties,
      finalOptions,
    );
  } catch (error) {
    throw materializeLanceError(error);
  }
  return new LocalConnection(nativeConn);
}

export {
  Catalog,
  CatalogOptions,
  DatabaseNames,
  connectCatalog,
} from "./catalog";

export { Listing, ListingOptions } from "./listing";

export type { CompactionResult } from "./compaction";
export type { CleanupOptions, CleanupPlan, CleanupResult } from "./cleanup";

export type {
  PrewarmDataPlan,
  PrewarmDataResult,
  PrewarmPruningSummary,
} from "./prewarm";

export type { QueryParameters, QueryParameterValue } from "./sql";

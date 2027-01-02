// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { Connection, LocalConnection } from "./connection";
import { bindErrorTranslator, materializeLanceError } from "./errors";
import { type HeaderProvider, resolveHeaders } from "./header";
import {
  JsHeaderProvider,
  Catalog as NativeCatalog,
  CatalogOptions as NativeCatalogOptions,
  DatabaseNames as NativeDatabaseNames,
} from "./native.js";
import { OAuthConfig } from "./oauth";
import { isPlainRecord } from "./schema";

/** Options shared by a catalog and the database connections it returns. */
export interface CatalogOptions
  extends Omit<NativeCatalogOptions, "oauthConfig"> {
  oauthConfig?: OAuthConfig;
  /** Called for each request to supply authentication headers. */
  headerProvider?:
    | HeaderProvider
    | (() => Record<string, string> | Promise<Record<string, string>>);
}

/**
 * A lazy async iterator of database names with pagination state.
 * Returned by {@link Catalog.listDatabases}.
 */
export class DatabaseNames implements AsyncIterableIterator<string> {
  private readonly inner: NativeDatabaseNames;

  /** @hidden */
  constructor(inner: NativeDatabaseNames) {
    this.inner = bindErrorTranslator(inner);
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<string> {
    return this;
  }

  /** Fetch the next name, requesting another page only when needed. */
  async next(): Promise<IteratorResult<string>> {
    const value = await this.inner.next();
    return value == null
      ? { done: true, value: undefined }
      : { done: false, value };
  }

  /** Number of names available without another REST request. */
  numPageResults(): number {
    return this.inner.numPageResults();
  }

  /**
   * Token for the next REST request. Initially this is the supplied starting token.
   * Returns undefined after the final page is fetched, even if names remain cached.
   * Drain the cache before saving a token to avoid skipping names when resuming.
   * A failed request terminates iteration and retains its token for a new iterator.
   */
  pageToken(): string | undefined {
    return this.inner.pageToken() ?? undefined;
  }
}

/** A remote catalog manages databases through the server's root namespace. */
export class Catalog {
  private readonly inner: NativeCatalog;

  /** @hidden */
  constructor(inner: NativeCatalog) {
    this.inner = bindErrorTranslator(inner);
  }

  /** The root namespace endpoint. */
  get uri(): string {
    return this.inner.uri;
  }

  /** Create a database, or open an existing database when existOk is true. */
  async createDatabase(
    name: string,
    options: { existOk?: boolean } = {},
  ): Promise<Connection> {
    return new LocalConnection(
      await this.inner.createDatabase(name, options.existOk),
    );
  }

  /** Connect to an existing database by its logical name. */
  async connectDatabase(name: string): Promise<Connection> {
    return new LocalConnection(await this.inner.connectDatabase(name));
  }

  /**
   * Drop a database. A nonempty database is an error unless `cascade` is set,
   * which drops everything in it first; the name stays taken until the server
   * finishes cleaning up their storage.
   */
  async dropDatabase(
    name: string,
    options: { ignoreMissing?: boolean; cascade?: boolean } = {},
  ): Promise<void> {
    await this.inner.dropDatabase(name, options.ignoreMissing, options.cascade);
  }

  /**
   * Iterate lazily over all database names using `for await...of`.
   * pageToken resumes from a saved token; omitted starts at the beginning.
   * pageLimit limits each REST response, not the total; omitted uses the server default.
   * Request errors are raised during iteration and terminate the iterator.
   *
   * @example
   * ```ts
   * for await (const name of catalog.listDatabases({ pageLimit: 20 })) {
   *   console.log(name);
   * }
   * ```
   */
  listDatabases(
    options: { pageLimit?: number; pageToken?: string } = {},
  ): DatabaseNames {
    if (!isPlainRecord(options)) {
      throw new Error("Database list options must be a plain object");
    }
    const { pageLimit, pageToken } = options;
    if (
      pageLimit !== undefined &&
      (!Number.isInteger(pageLimit) || pageLimit <= 0 || pageLimit > 2147483647)
    ) {
      throw new Error(
        "Database list limit must be an integer between 1 and 2147483647",
      );
    }
    if (pageToken !== undefined && typeof pageToken !== "string") {
      throw new Error("Database list pageToken must be a string");
    }
    return new DatabaseNames(this.inner.listDatabases(pageToken, pageLimit));
  }
}

/**
 * Connect to an HTTP(S) catalog endpoint. Catalog requests omit database-selection
 * headers; opened database connections inherit authentication and client options.
 *
 * @example
 * ```ts
 * const catalog = await connectCatalog("https://my-server.example", { apiKey: "secret" });
 * const db = await catalog.createDatabase("analytics", { existOk: true });
 * for await (const name of catalog.listDatabases({ pageLimit: 20 })) {
 *   console.log(name);
 * }
 * ```
 */
export async function connectCatalog(
  endpoint: string,
  options: CatalogOptions = {},
): Promise<Catalog> {
  const { headerProvider, ...nativeOptions } = options;
  const provider = headerProvider
    ? new JsHeaderProvider(async () =>
        typeof headerProvider === "function"
          ? headerProvider()
          : resolveHeaders(headerProvider),
      )
    : undefined;
  // Keep the await in a direct try/catch rather than a closure so V8 does not
  // promote `provider` into the shared lexical context held by
  // `JsHeaderProvider`'s ThreadsafeFunction callback (which would form an
  // uncollectable GC cycle and keep the Node event loop alive).
  try {
    return new Catalog(
      await NativeCatalog.new(endpoint, nativeOptions, provider),
    );
  } catch (error) {
    throw materializeLanceError(error);
  }
}

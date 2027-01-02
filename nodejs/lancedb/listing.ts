// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  isAnyArrayBuffer,
  isBoxedPrimitive,
  isDate,
  isMap,
  isNativeError,
  isPromise,
  isRegExp,
  isSet,
} from "node:util/types";
import { bindErrorTranslator } from "./errors";

/** Pagination controls for lazy resource listings. */
export interface ListingOptions {
  /** Starting continuation token; omitted starts at the beginning. */
  pageToken?: string;
  /** Maximum results per request, not a limit on the whole listing. */
  pageLimit?: number;
}

function isListingOptionsObject(value: unknown): value is ListingOptions {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    !ArrayBuffer.isView(value) &&
    !isAnyArrayBuffer(value) &&
    !isBoxedPrimitive(value) &&
    !isDate(value) &&
    !isMap(value) &&
    !isNativeError(value) &&
    !isPromise(value) &&
    !isSet(value) &&
    !isRegExp(value)
  );
}

/** @internal */
export function validateListingOptions(
  options?: ListingOptions,
): ListingOptions {
  if (options !== undefined && !isListingOptionsObject(options)) {
    throw new Error("Listing options must be an object");
  }
  const pageLimit = options?.pageLimit;
  if (
    pageLimit !== undefined &&
    (!Number.isInteger(pageLimit) || pageLimit <= 0 || pageLimit > 2147483647)
  ) {
    throw new Error(
      "Listing page limit must be an integer between 1 and 2147483647",
    );
  }
  const pageToken = options?.pageToken;
  if (pageToken !== undefined && typeof pageToken !== "string") {
    throw new Error("Listing page token must be a string");
  }
  const normalized: ListingOptions = {};
  if (pageToken !== undefined) {
    normalized.pageToken = pageToken;
  }
  if (pageLimit !== undefined) {
    normalized.pageLimit = pageLimit;
  }
  return normalized;
}

/**
 * A lazy async iterator over database resources with pagination state.
 * Requests occur during iteration; request errors terminate the iterator.
 *
 * @example
 * ```ts
 * for await (const name of connection.listViews([], { pageLimit: 20 })) {
 *   console.log(name);
 * }
 * ```
 */
export class Listing<T> implements AsyncIterableIterator<T> {
  /** @hidden */
  constructor(
    private readonly inner: {
      next(): Promise<T | null | undefined>;
      numPageResults(): number;
      pageToken(): string | null | undefined;
    },
  ) {
    bindErrorTranslator(inner);
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<T> {
    return this;
  }

  /** Fetch the next item, requesting another page only when needed. */
  async next(): Promise<IteratorResult<T>> {
    const value = await this.inner.next();
    return value == null
      ? { done: true, value: undefined }
      : { done: false, value };
  }

  /** Number of cached items available without another request. */
  numPageResults(): number {
    return this.inner.numPageResults();
  }

  /**
   * Token for the next request. Initially this is the supplied starting token.
   * Returns undefined after fetching the final page, even with cached items.
   * Drain the cache before saving a token to avoid skipping items on resumption.
   * Failed requests terminate iteration and retain their token for a new iterator.
   */
  pageToken(): string | undefined {
    return this.inner.pageToken() ?? undefined;
  }
}

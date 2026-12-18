// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

/** Default maximum number of retry attempts for transient embedding errors. */
export const DEFAULT_MAX_RETRIES = 7;

const DEFAULT_INITIAL_DELAY_MS = 1000;
const DEFAULT_EXPONENTIAL_BASE = 2;
const DEFAULT_MAX_DELAY_MS = 60_000;

// HTTP statuses in the 4xx range that are worth retrying: request timeout,
// conflict (OpenAI SDK treats it as transient), and rate limiting.
const RETRYABLE_CLIENT_STATUSES = new Set([408, 409, 429]);

// Error class names for permanent configuration, trust, or client-side failures.
const NON_RETRYABLE_ERROR_NAMES = new Set([
  "UntrustedEmbeddingConfigError",
  "AuthenticationError",
  "PermissionDeniedError",
  "BadRequestError",
  "NotFoundError",
  "UnprocessableEntityError",
]);

// AWS error codes reported with a 4xx status that are transient.
const RETRYABLE_AWS_ERROR_CODE_PREFIXES = [
  "Throttl",
  "TooManyRequests",
  "RequestLimitExceeded",
  "ProvisionedThroughputExceeded",
  "ModelNotReady",
  "ModelTimeout",
];

/**
 * Configuration for {@link retryWithExponentialBackoff}.
 */
export interface RetryOptions {
  /** Maximum number of retries after the initial attempt (default: `7`). Set `0` to disable retries. */
  maxRetries?: number;
  /** Initial backoff delay in milliseconds before exponential scaling (default: `1000`). */
  initialDelayMs?: number;
  /** Exponential multiplier applied to the delay on each retry (default: `2`). */
  exponentialBase?: number;
  /** Maximum delay between attempts in milliseconds (default: `60000`). */
  maxDelayMs?: number;
  /**
   * Whether to apply equal jitter so the actual wait lies in `[delay / 2, delay]`
   * (default: `true`).
   */
  jitter?: boolean;
  /** Optional predicate that returns `true` for additional non-retryable errors. */
  doNotRetry?: (error: unknown) => boolean;
  /** Optional abort signal to cancel pending retry waits. */
  signal?: AbortSignal;
  /**
   * Optional sleep implementation (defaults to `setTimeout`).
   * @internal
   */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  /**
   * Optional random number generator returning a value in `[0, 1)` (defaults to `Math.random`).
   * @internal
   */
  random?: () => number;
}

/**
 * Validate a `maxRetries` configuration value.
 * @internal
 */
export function validateMaxRetries(value: unknown): number {
  if (
    typeof value !== "number" ||
    !Number.isInteger(value) ||
    !Number.isFinite(value) ||
    value < 0
  ) {
    throw new RangeError(
      `maxRetries must be a non-negative integer, got: ${String(value)}`,
    );
  }
  return value;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value === "object" && value !== null) {
    return value as Record<string, unknown>;
  }
  return undefined;
}

function getHttpStatus(error: unknown): number | undefined {
  const err = asRecord(error);
  if (!err) {
    return undefined;
  }

  const response = asRecord(err.response);
  const responseMeta = asRecord(response?.ResponseMetadata);
  const awsMeta = asRecord(err.$metadata);

  const candidates: unknown[] = [
    err.status,
    err.statusCode,
    err.status_code,
    err.httpStatus,
    err.http_status,
    response?.status,
    response?.statusCode,
    response?.status_code,
    responseMeta?.HTTPStatusCode,
    awsMeta?.httpStatusCode,
    err.code,
  ];

  for (const status of candidates) {
    if (
      typeof status === "number" &&
      Number.isInteger(status) &&
      status >= 100 &&
      status <= 599
    ) {
      return status;
    }
  }
  return undefined;
}

function hasRetryableAwsCode(error: Record<string, unknown>): boolean {
  const response = asRecord(error.response);
  const responseError = asRecord(response?.Error);
  const candidates = [error.name, error.code, error.Code, responseError?.Code];
  for (const code of candidates) {
    if (
      typeof code === "string" &&
      RETRYABLE_AWS_ERROR_CODE_PREFIXES.some((prefix) =>
        code.startsWith(prefix),
      )
    ) {
      return true;
    }
  }
  return false;
}

/**
 * Return `true` when `error` is a permanent failure that should not be retried.
 *
 * Untrusted embedding configuration errors, known permanent provider SDK errors
 * (such as `AuthenticationError`), and HTTP 4xx errors other than 408, 409, 429
 * (and transient AWS throttling 400 codes) are treated as non-retryable.
 * Errors without a recognized status code (e.g. network errors, timeouts, or
 * custom embedding provider errors) are treated as retryable.
 */
export function isNonRetryableError(error: unknown): boolean {
  const err = asRecord(error);
  if (!err) {
    return false;
  }

  if (typeof err.name === "string" && NON_RETRYABLE_ERROR_NAMES.has(err.name)) {
    return true;
  }

  const status = getHttpStatus(error);
  if (status !== undefined) {
    if (status < 400 || status >= 500) {
      return false;
    }
    if (RETRYABLE_CLIENT_STATUSES.has(status)) {
      return false;
    }
    if (hasRetryableAwsCode(err)) {
      return false;
    }
    return true;
  }

  return false;
}

/**
 * Abortable sleep helper.
 * @internal
 */
export function sleepWithAbort(
  ms: number,
  signal?: AbortSignal,
): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(
      signal.reason ?? new Error("Embedding retry aborted"),
    );
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error("Embedding retry aborted"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Execute an asynchronous operation with exponential backoff retries.
 *
 * Only errors that may succeed when repeated are retried: HTTP 408, 409, 429,
 * 5xx responses, transient AWS throttling errors, and errors without a
 * recognized HTTP status code. Permanent 4xx failures (such as 400, 401, 403,
 * 404, 422) and {@link UntrustedEmbeddingConfigError} are rethrown immediately.
 *
 * Before retry `n` (1-indexed), the base delay is
 * `min(initialDelayMs * exponentialBase ** n, maxDelayMs)`. When `jitter` is
 * enabled (default), equal jitter scales the wait into `[delay / 2, delay]`.
 */
export async function retryWithExponentialBackoff<T>(
  fn: () => Promise<T>,
  options: RetryOptions = {},
): Promise<T> {
  const maxRetries = validateMaxRetries(
    options.maxRetries ?? DEFAULT_MAX_RETRIES,
  );
  const initialDelayMs = options.initialDelayMs ?? DEFAULT_INITIAL_DELAY_MS;
  const exponentialBase = options.exponentialBase ?? DEFAULT_EXPONENTIAL_BASE;
  const maxDelayMs = options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS;
  const jitter = options.jitter ?? true;
  const doNotRetry = options.doNotRetry;
  const signal = options.signal;
  const sleep = options.sleep ?? sleepWithAbort;
  const random = options.random ?? Math.random;

  if (!Number.isFinite(initialDelayMs) || initialDelayMs < 0) {
    throw new RangeError(
      `initialDelayMs must be a non-negative finite number, got: ${initialDelayMs}`,
    );
  }
  if (!Number.isFinite(maxDelayMs) || maxDelayMs < 0) {
    throw new RangeError(
      `maxDelayMs must be a non-negative finite number, got: ${maxDelayMs}`,
    );
  }
  if (!Number.isFinite(exponentialBase) || exponentialBase < 1) {
    throw new RangeError(
      `exponentialBase must be a finite number >= 1, got: ${exponentialBase}`,
    );
  }

  let numRetries = 0;
  let delay = initialDelayMs;

  while (true) {
    if (signal?.aborted) {
      throw signal.reason ?? new Error("Embedding retry aborted");
    }
    try {
      return await fn();
    } catch (error) {
      if (isNonRetryableError(error) || doNotRetry?.(error)) {
        throw error;
      }

      numRetries += 1;
      if (numRetries > maxRetries) {
        throw error;
      }

      delay = Math.min(delay * exponentialBase, maxDelayMs);
      const sleepMs = jitter ? delay / 2 + (random() * delay) / 2 : delay;
      console.warn(
        `Embedding error occurred: ${error instanceof Error ? error.message : String(error)}. ` +
          `Retrying in ${sleepMs}ms (retry ${numRetries} of ${maxRetries}).`,
      );
      await sleep(sleepMs, signal);
    }
  }
}

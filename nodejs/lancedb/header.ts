// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

/**
 * Header providers for LanceDB Enterprise connections.
 *
 * This module provides a flexible header management framework for LanceDB remote
 * connections, allowing users to implement custom header strategies for
 * authentication, request tracking, custom metadata, or any other header-based
 * requirements.
 *
 * @module header
 */

/**
 * Abstract base class for providing custom headers for each request.
 *
 * Users can implement this interface to provide dynamic headers for various purposes
 * such as authentication (OAuth tokens, API keys), request tracking (correlation IDs),
 * custom metadata, or any other header-based requirements. The provider is called
 * before each request to ensure fresh header values are always used.
 * Return a UUID as `x-request-id` to choose the request ID shown in errors and logs;
 * LanceDB Enterprise replaces values that are not UUIDs. Retried reads and
 * single-request adds keep the first request ID. On each add retry, the SDK
 * calls the provider again to refresh other headers, including authorization.
 * SQL queries generate their own request IDs.
 *
 * @example
 * Simple JWT token provider:
 * ```typescript
 * class JWTProvider extends HeaderProvider {
 *   constructor(private token: string) {
 *     super();
 *   }
 *
 *   getHeaders(): Record<string, string> {
 *     return { authorization: `Bearer ${this.token}` };
 *   }
 * }
 * ```
 *
 * @example
 * Provider with request tracking:
 * ```typescript
 * class RequestTrackingProvider extends HeaderProvider {
 *   constructor(private sessionId: string) {
 *     super();
 *   }
 *
 *   getHeaders(): Record<string, string> {
 *     return {
 *       "X-Session-Id": this.sessionId,
 *       "X-Request-Id": crypto.randomUUID()
 *     };
 *   }
 * }
 * ```
 */
export abstract class HeaderProvider {
  /**
   * Get the latest headers to be added to requests.
   *
   * This method is called before each request to the remote LanceDB server.
   * Implementations should return headers that will be merged with existing headers.
   *
   * @returns Dictionary of header names to values to add to the request.
   * @throws If unable to fetch headers, the exception will be propagated and the request will fail.
   */
  abstract getHeaders(): Record<string, string>;
}

/**
 * Example implementation: A simple header provider that returns static headers.
 *
 * This is an example implementation showing how to create a HeaderProvider
 * for cases where headers don't change during the session.
 *
 * @example
 * ```typescript
 * const provider = new StaticHeaderProvider({
 *   authorization: "Bearer my-token",
 *   "X-Custom-Header": "custom-value"
 * });
 * const headers = provider.getHeaders();
 * // Returns: {authorization: 'Bearer my-token', 'X-Custom-Header': 'custom-value'}
 * ```
 */
export class StaticHeaderProvider extends HeaderProvider {
  private _headers: Record<string, string>;

  /**
   * Initialize with static headers.
   * @param headers - Headers to return for every request.
   */
  constructor(headers: Record<string, string>) {
    super();
    this._headers = { ...headers };
  }

  /**
   * Return the static headers.
   * @returns Copy of the static headers.
   */
  getHeaders(): Record<string, string> {
    return { ...this._headers };
  }
}

/**
 * Token response from OAuth provider.
 * @public
 */
export interface TokenResponse {
  accessToken: string;
  expiresIn?: number;
}

/**
 * Example implementation: OAuth token provider with automatic refresh.
 *
 * This is an example implementation showing how to manage OAuth tokens
 * with automatic refresh when they expire.
 *
 * @example
 * ```typescript
 * async function fetchToken(): Promise<TokenResponse> {
 *   const response = await fetch("https://oauth.example.com/token", {
 *     method: "POST",
 *     body: JSON.stringify({
 *       grant_type: "client_credentials",
 *       client_id: "your-client-id",
 *       client_secret: "your-client-secret"
 *     }),
 *     headers: { "Content-Type": "application/json" }
 *   });
 *   const data = await response.json();
 *   return {
 *     accessToken: data.access_token,
 *     expiresIn: data.expires_in
 *   };
 * }
 *
 * // The token is fetched before the first request and again before it expires.
 * const provider = new OAuthHeaderProvider(fetchToken);
 * const db = await connect("db://my-database", options, provider);
 * ```
 */
export class OAuthHeaderProvider extends HeaderProvider {
  private _tokenFetcher: () => Promise<TokenResponse> | TokenResponse;
  private _refreshBufferSeconds: number;
  private _currentToken: string | null = null;
  private _tokenExpiresAt: number | null = null;
  private _refreshPromise: Promise<void> | null = null;

  /**
   * Initialize the OAuth provider.
   * @param tokenFetcher - Function to fetch new tokens. Should return object with 'accessToken' and optionally 'expiresIn'.
   * @param refreshBufferSeconds - How many seconds before expiry to refresh
   * the token. Must be finite and non-negative. Defaults to 300 (5 minutes).
   * @throws `TypeError` if `tokenFetcher` is not a function.
   * @throws `RangeError` if `refreshBufferSeconds` is not a finite, non-negative number.
   */
  constructor(
    tokenFetcher: () => Promise<TokenResponse> | TokenResponse,
    refreshBufferSeconds: number = 300,
  ) {
    super();
    if (typeof tokenFetcher !== "function") {
      throw new TypeError("tokenFetcher must be a function");
    }
    if (
      typeof refreshBufferSeconds !== "number" ||
      !Number.isFinite(refreshBufferSeconds) ||
      refreshBufferSeconds < 0
    ) {
      throw new RangeError(
        "refreshBufferSeconds must be a finite, non-negative number",
      );
    }
    this._tokenFetcher = tokenFetcher;
    this._refreshBufferSeconds = refreshBufferSeconds;
  }

  /**
   * Check if token needs refresh.
   */
  private _needsRefresh(): boolean {
    if (this._currentToken === null) {
      return true;
    }

    if (this._tokenExpiresAt === null) {
      // No expiration info, assume token is valid
      return false;
    }

    // Refresh if we're within the buffer time of expiration
    const now = Date.now() / 1000;
    return now >= this._tokenExpiresAt - this._refreshBufferSeconds;
  }

  /**
   * Check if there is no token or its lifetime has ended.
   */
  private _isExpired(): boolean {
    return (
      this._currentToken === null ||
      (this._tokenExpiresAt !== null &&
        Date.now() / 1000 >= this._tokenExpiresAt)
    );
  }

  /**
   * Refresh the token if it's expired or close to expiring.
   */
  private async _refreshTokenIfNeeded(force = false): Promise<void> {
    if (!force && !this._needsRefresh()) {
      return;
    }

    // If refresh is already in progress, wait for it
    if (this._refreshPromise) {
      await this._refreshPromise;
      return;
    }

    // Start refresh. Clear _refreshPromise inside the IIFE finally so no
    // microtask window remains after settlement, and guard assignment with
    // `settled` so synchronous throws in _tokenFetcher() never cache a
    // rejected promise.
    let refreshPromise: Promise<void> | null = null;
    let settled = false;
    refreshPromise = (async () => {
      try {
        const tokenData = await this._tokenFetcher();

        const accessToken = tokenData?.accessToken;
        if (typeof accessToken !== "string" || accessToken.length === 0) {
          throw new Error("Token fetcher did not return 'accessToken'");
        }

        // Set expiration if provided (0 / negative means already expired)
        if (
          typeof tokenData.expiresIn === "number" &&
          Number.isFinite(tokenData.expiresIn)
        ) {
          this._tokenExpiresAt = Date.now() / 1000 + tokenData.expiresIn;
        } else {
          // Token doesn't expire or expiration unknown
          this._tokenExpiresAt = null;
        }
        this._currentToken = accessToken;
      } finally {
        settled = true;
        if (this._refreshPromise === refreshPromise) {
          this._refreshPromise = null;
        }
      }
    })();

    if (!settled) {
      this._refreshPromise = refreshPromise;
    }
    await refreshPromise;
  }

  /**
   * Refresh the token before a request. If that fails while the current token
   * is still valid, keep using the current token.
   */
  private async _ensureFreshToken(): Promise<void> {
    try {
      await this._refreshTokenIfNeeded();
    } catch (error) {
      if (this._isExpired()) {
        throw error;
      }
    }
  }

  /**
   * Get OAuth headers for the current token.
   *
   * This method is synchronous, so it does not fetch or refresh the token.
   * Connections refresh the token when needed before they call it. Call
   * {@link refreshToken} first when you call this method yourself.
   * @returns Headers with Bearer token authorization.
   * @throws If no token has been fetched yet.
   */
  getHeaders(): Record<string, string> {
    if (!this._currentToken && !this._refreshPromise) {
      // Synchronously trigger refresh - this is a limitation of the current implementation
      throw new Error(
        "Token not initialized. Call refreshToken() first or use async initialization.",
      );
    }

    if (!this._currentToken) {
      throw new Error("Failed to obtain OAuth token");
    }

    return {
      authorization: `Bearer ${this._currentToken}`,
      "x-lancedb-credential-type": "oidc",
    };
  }

  /**
   * Manually refresh the token, even if it has not expired.
   * Connections do this when needed. Call it before you call getHeaders() yourself.
   */
  async refreshToken(): Promise<void> {
    await this._refreshTokenIfNeeded(true);
  }
}

/**
 * Get the headers for one request, refreshing an OAuth token first if needed.
 */
export async function resolveHeaders(
  provider: HeaderProvider,
): Promise<Record<string, string>> {
  if (provider instanceof OAuthHeaderProvider) {
    await provider["_ensureFreshToken"]();
  }
  return provider.getHeaders();
}

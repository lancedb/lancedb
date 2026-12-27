// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { OAuthHeaderProvider, type TokenResponse } from "../lancedb/header";

describe("OAuthHeaderProvider refresh retry", () => {
  it("retries after a synchronous throw in tokenFetcher", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      if (attempts === 1) {
        throw new Error("sync token fetch failure");
      }
      return { accessToken: "recovered-sync-token", expiresIn: 3600 };
    });

    await expect(provider.refreshToken()).rejects.toThrow(
      "sync token fetch failure",
    );
    expect(attempts).toBe(1);

    await expect(provider.refreshToken()).resolves.toBeUndefined();
    expect(attempts).toBe(2);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer recovered-sync-token",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("retries after an asynchronous rejection in tokenFetcher", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(async () => {
      attempts += 1;
      await Promise.resolve();
      if (attempts === 1) {
        throw new Error("async token fetch failure");
      }
      return { accessToken: "recovered-async-token", expiresIn: 3600 };
    });

    await expect(provider.refreshToken()).rejects.toThrow(
      "async token fetch failure",
    );
    expect(attempts).toBe(1);

    await expect(provider.refreshToken()).resolves.toBeUndefined();
    expect(attempts).toBe(2);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer recovered-async-token",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("retries after missing or empty accessToken error", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      if (attempts === 1) {
        return {} as TokenResponse;
      }
      if (attempts === 2) {
        return { accessToken: "", expiresIn: 3600 };
      }
      return { accessToken: "recovered-missing-token", expiresIn: 3600 };
    });

    await expect(provider.refreshToken()).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    await expect(provider.refreshToken()).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    expect(attempts).toBe(2);

    await expect(provider.refreshToken()).resolves.toBeUndefined();
    expect(attempts).toBe(3);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer recovered-missing-token",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("shares the same in-flight refresh promise across concurrent callers on async success and failure", async () => {
    let attempts = 0;
    let resolveFirst!: (value: TokenResponse) => void;
    let rejectSecond!: (reason?: unknown) => void;

    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      if (attempts === 1) {
        return new Promise<TokenResponse>((resolve) => {
          resolveFirst = resolve;
        });
      }
      if (attempts === 2) {
        return new Promise<TokenResponse>((_resolve, reject) => {
          rejectSecond = reject;
        });
      }
      return { accessToken: "final-token", expiresIn: 3600 };
    });

    const p1 = provider.refreshToken();
    const p2 = provider.refreshToken();
    expect(attempts).toBe(1);

    resolveFirst({ accessToken: "first-token", expiresIn: 3600 });
    await Promise.all([p1, p2]);
    expect(attempts).toBe(1);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer first-token",
      "x-lancedb-credential-type": "oidc",
    });

    const p3 = provider.refreshToken();
    const p4 = provider.refreshToken();
    expect(attempts).toBe(2);

    rejectSecond(new Error("concurrent async failure"));
    await expect(p3).rejects.toThrow("concurrent async failure");
    await expect(p4).rejects.toThrow("concurrent async failure");

    await expect(provider.refreshToken()).resolves.toBeUndefined();
    expect(attempts).toBe(3);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer final-token",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("allows immediate retry after a synchronous throw without leaving a failed refresh in flight", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      if (attempts === 1) {
        throw new Error("concurrent sync failure");
      }
      return { accessToken: "recovered-after-concurrent-sync" };
    });

    const p1 = provider.refreshToken();
    const p2 = provider.refreshToken();

    await expect(p1).rejects.toThrow("concurrent sync failure");
    await expect(p2).resolves.toBeUndefined();
    expect(attempts).toBe(2);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer recovered-after-concurrent-sync",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("does not erase a freshly fetched token when a staggered refreshToken() starts after resolution", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(() =>
      Promise.resolve({ accessToken: `test${++attempts}` }),
    );

    const first = provider.refreshToken();
    await Promise.resolve();
    const second = provider.refreshToken();
    await Promise.all([first, second]);

    expect(attempts).toBe(2);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer test2",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("preserves an initialized valid token during and after failed concurrent refreshes", async () => {
    let attempts = 0;
    let mode:
      | "init"
      | "missing"
      | "empty"
      | "non-string"
      | "async-reject"
      | "sync-throw"
      | "valid-new" = "init";
    let resolveInFlight!: (value: TokenResponse) => void;
    let rejectInFlight!: (reason?: unknown) => void;

    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      if (mode === "init") {
        return { accessToken: "old-token", expiresIn: 3600 };
      }
      if (mode === "missing") {
        return new Promise<TokenResponse>((resolve) => {
          resolveInFlight = resolve;
        });
      }
      if (mode === "empty") {
        return new Promise<TokenResponse>((resolve) => {
          resolveInFlight = resolve;
        });
      }
      if (mode === "non-string") {
        return new Promise<TokenResponse>((resolve) => {
          resolveInFlight = resolve;
        });
      }
      if (mode === "async-reject") {
        return new Promise<TokenResponse>((_resolve, reject) => {
          rejectInFlight = reject;
        });
      }
      if (mode === "sync-throw") {
        throw new Error("sync replacement failure");
      }
      return new Promise<TokenResponse>((resolve) => {
        resolveInFlight = resolve;
      });
    });

    await provider.refreshToken();
    expect(attempts).toBe(1);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });

    // 1. Missing accessToken
    mode = "missing";
    const missing1 = provider.refreshToken();
    const missing2 = provider.refreshToken();
    expect(attempts).toBe(2);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });
    resolveInFlight({ expiresIn: 3600 } as TokenResponse);
    await expect(missing1).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    await expect(missing2).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });

    // 2. Empty accessToken
    mode = "empty";
    const empty1 = provider.refreshToken();
    const empty2 = provider.refreshToken();
    expect(attempts).toBe(3);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });
    resolveInFlight({ accessToken: "", expiresIn: 3600 });
    await expect(empty1).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    await expect(empty2).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });

    // 3. Non-string accessToken
    mode = "non-string";
    const nonString1 = provider.refreshToken();
    const nonString2 = provider.refreshToken();
    expect(attempts).toBe(4);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });
    resolveInFlight({
      accessToken: 123 as unknown as string,
      expiresIn: 3600,
    });
    await expect(nonString1).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    await expect(nonString2).rejects.toThrow(
      "Token fetcher did not return 'accessToken'",
    );
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });

    // 4. Async rejection
    mode = "async-reject";
    const asyncErr1 = provider.refreshToken();
    const asyncErr2 = provider.refreshToken();
    expect(attempts).toBe(5);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });
    rejectInFlight(new Error("async replacement failure"));
    await expect(asyncErr1).rejects.toThrow("async replacement failure");
    await expect(asyncErr2).rejects.toThrow("async replacement failure");
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });

    // 5. Sync throw
    mode = "sync-throw";
    const syncErr1 = provider.refreshToken();
    const syncErr2 = provider.refreshToken();
    await expect(syncErr1).rejects.toThrow("sync replacement failure");
    await expect(syncErr2).rejects.toThrow("sync replacement failure");
    expect(attempts).toBe(7);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });

    // 6. Valid replacement preserves old token while in flight, then updates
    mode = "valid-new";
    const valid1 = provider.refreshToken();
    const valid2 = provider.refreshToken();
    expect(attempts).toBe(8);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer old-token",
      "x-lancedb-credential-type": "oidc",
    });
    resolveInFlight({ accessToken: "new-token", expiresIn: 3600 });
    await Promise.all([valid1, valid2]);
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer new-token",
      "x-lancedb-credential-type": "oidc",
    });
  });

  it("refreshes on subsequent calls when expiresIn is 0", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      return { accessToken: `token-${attempts}`, expiresIn: 0 };
    });

    await provider.refreshToken();
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer token-1",
      "x-lancedb-credential-type": "oidc",
    });
    expect(attempts).toBe(1);

    await (
      provider as unknown as { _refreshTokenIfNeeded(): Promise<void> }
    )._refreshTokenIfNeeded();
    expect(provider.getHeaders()).toEqual({
      authorization: "Bearer token-2",
      "x-lancedb-credential-type": "oidc",
    });
    expect(attempts).toBe(2);
  });

  it("refreshes a token whose expiresIn is a numeric string", async () => {
    let attempts = 0;
    const provider = new OAuthHeaderProvider(() => {
      attempts += 1;
      return { accessToken: `token-${attempts}`, expiresIn: "3599" };
    });
    const refreshIfNeeded = () =>
      (
        provider as unknown as { _refreshTokenIfNeeded(): Promise<void> }
      )._refreshTokenIfNeeded();
    const now = Date.now();
    const clock = jest.spyOn(Date, "now").mockReturnValue(now);
    try {
      await refreshIfNeeded();
      await refreshIfNeeded();
      expect(attempts).toBe(1);

      clock.mockReturnValue(now + 3600 * 1000);
      await refreshIfNeeded();
      expect(attempts).toBe(2);
      expect(provider.getHeaders().authorization).toBe("Bearer token-2");
    } finally {
      clock.mockRestore();
    }
  });

  it.each(["", "soon"])(
    "keeps a token whose expiresIn is %p, which is not a number",
    async (expiresIn) => {
      let attempts = 0;
      const provider = new OAuthHeaderProvider(() => {
        attempts += 1;
        return { accessToken: `token-${attempts}`, expiresIn };
      });
      const refreshIfNeeded = () =>
        (
          provider as unknown as { _refreshTokenIfNeeded(): Promise<void> }
        )._refreshTokenIfNeeded();

      await refreshIfNeeded();
      await refreshIfNeeded();
      expect(attempts).toBe(1);
    },
  );
});

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

const create = jest.fn();

jest.mock("openai", () =>
  jest.fn().mockImplementation(() => ({ embeddings: { create } })),
);

import * as tmp from "tmp";
import { connect } from "../lancedb";
import { Float32 } from "../lancedb/arrow";
import {
  DEFAULT_MAX_RETRIES,
  EmbeddingFunction,
  type FunctionOptions,
  LanceSchema,
  TextEmbeddingFunction,
  UntrustedEmbeddingConfigError,
  UntrustedEmbeddingFunction,
  getRegistry,
  isNonRetryableError,
  register,
  retryWithExponentialBackoff,
} from "../lancedb/embedding";
import { OpenAIEmbeddingFunction } from "../lancedb/embedding/openai";

class HttpError extends Error {
  status?: number;
  statusCode?: number;
  response?: { status?: number };
  $metadata?: { httpStatusCode?: number };

  constructor(
    message: string,
    opts: {
      name?: string;
      status?: number;
      statusCode?: number;
      response?: { status?: number };
      $metadata?: { httpStatusCode?: number };
    } = {},
  ) {
    super(message);
    if (opts.name) {
      this.name = opts.name;
    }
    this.status = opts.status;
    this.statusCode = opts.statusCode;
    this.response = opts.response;
    this.$metadata = opts.$metadata;
  }
}

const noopSleep = async (): Promise<void> => Promise.resolve();

interface MockOptions extends FunctionOptions {
  failTimes?: number;
  errorFactory?: () => Error;
}

class FlakyTextEmbedding extends TextEmbeddingFunction<MockOptions> {
  attempts = 0;
  #failTimes: number;
  #errorFactory: () => Error;

  constructor(optionsRaw: Partial<MockOptions> = {}) {
    super();
    const options = this.resolveVariables(optionsRaw);
    this.#failTimes = options.failTimes ?? 0;
    this.#errorFactory =
      options.errorFactory ??
      (() => new HttpError("rate limited", { status: 429 }));
  }

  ndims(): number {
    return 2;
  }

  async generateEmbeddings(texts: string[]): Promise<number[][]> {
    this.attempts += 1;
    if (this.attempts <= this.#failTimes) {
      throw this.#errorFactory();
    }
    return texts.map((_, idx) => [idx, idx + 1]);
  }
}

describe("retryWithExponentialBackoff", () => {
  let warnSpy: jest.SpyInstance;

  beforeEach(() => {
    warnSpy = jest.spyOn(console, "warn").mockImplementation(() => undefined);
  });

  afterEach(() => {
    warnSpy.mockRestore();
  });

  it("retries transient HTTP and unknown errors until success", async () => {
    const delays: number[] = [];
    const errors = [
      new HttpError("rate limited", { status: 429 }),
      new HttpError("timeout", { statusCode: 408 }),
      new HttpError("conflict", { response: { status: 409 } }),
      new HttpError("server error", { $metadata: { httpStatusCode: 503 } }),
      new Error("socket hang up"),
    ];
    let attempt = 0;

    const result = await retryWithExponentialBackoff(
      async () => {
        if (attempt < errors.length) {
          throw errors[attempt++];
        }
        return "ok";
      },
      {
        maxRetries: 5,
        initialDelayMs: 100,
        exponentialBase: 2,
        maxDelayMs: 1000,
        jitter: false,
        sleep: async (ms) => {
          delays.push(ms);
        },
      },
    );

    expect(result).toBe("ok");
    expect(attempt).toBe(5);
    expect(delays).toEqual([200, 400, 800, 1000, 1000]);
  });

  it("applies equal jitter in [delay / 2, delay]", async () => {
    const delays: number[] = [];
    let attempt = 0;

    await retryWithExponentialBackoff(
      async () => {
        attempt += 1;
        if (attempt <= 2) {
          throw new HttpError("rate limited", { status: 429 });
        }
        return "done";
      },
      {
        maxRetries: 3,
        initialDelayMs: 100,
        exponentialBase: 2,
        jitter: true,
        random: () => 0.5,
        sleep: async (ms) => {
          delays.push(ms);
        },
      },
    );

    // delay 1 = 200 -> 100 + 0.5 * 100 = 150
    // delay 2 = 400 -> 200 + 0.5 * 200 = 300
    expect(delays).toEqual([150, 300]);
  });

  it("stops after maxRetries attempts and rethrows the final error", async () => {
    let attempts = 0;
    const delays: number[] = [];

    await expect(
      retryWithExponentialBackoff(
        async () => {
          attempts += 1;
          throw new HttpError(`rate limit #${attempts}`, { status: 429 });
        },
        {
          maxRetries: 3,
          initialDelayMs: 10,
          jitter: false,
          sleep: async (ms) => {
            delays.push(ms);
          },
        },
      ),
    ).rejects.toThrow("rate limit #4");

    expect(attempts).toBe(4);
    expect(delays).toHaveLength(3);
  });

  it("disables retries when maxRetries is 0", async () => {
    let attempts = 0;
    const sleep = jest.fn(noopSleep);

    await expect(
      retryWithExponentialBackoff(
        async () => {
          attempts += 1;
          throw new HttpError("rate limited", { status: 429 });
        },
        { maxRetries: 0, sleep },
      ),
    ).rejects.toThrow("rate limited");

    expect(attempts).toBe(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it.each([
    ["400 Bad Request", new HttpError("bad request", { status: 400 })],
    ["401 Unauthorized", new HttpError("unauthorized", { status: 401 })],
    ["403 Forbidden", new HttpError("forbidden", { statusCode: 403 })],
    [
      "404 Not Found",
      new HttpError("not found", { response: { status: 404 } }),
    ],
    [
      "422 Unprocessable Entity",
      new HttpError("unprocessable", { $metadata: { httpStatusCode: 422 } }),
    ],
    [
      "OpenAI AuthenticationError without status",
      new HttpError("bad key", { name: "AuthenticationError" }),
    ],
    [
      "UntrustedEmbeddingConfigError",
      new UntrustedEmbeddingConfigError("untrusted"),
    ],
  ])("does not retry permanent failure: %s", async (_label, err) => {
    expect(isNonRetryableError(err)).toBe(true);
    let attempts = 0;
    const sleep = jest.fn(noopSleep);

    await expect(
      retryWithExponentialBackoff(
        async () => {
          attempts += 1;
          throw err;
        },
        { maxRetries: 5, sleep },
      ),
    ).rejects.toBe(err);

    expect(attempts).toBe(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it("retries AWS 400 throttling errors", async () => {
    const awsThrottle = new HttpError("throttled", {
      name: "ThrottlingException",
      $metadata: { httpStatusCode: 400 },
    });
    expect(isNonRetryableError(awsThrottle)).toBe(false);

    let attempts = 0;
    const result = await retryWithExponentialBackoff(
      async () => {
        attempts += 1;
        if (attempts === 1) {
          throw awsThrottle;
        }
        return "recovered";
      },
      { maxRetries: 2, sleep: noopSleep },
    );
    expect(result).toBe("recovered");
    expect(attempts).toBe(2);
  });

  it("respects custom doNotRetry predicate", async () => {
    let attempts = 0;
    const sleep = jest.fn(noopSleep);

    await expect(
      retryWithExponentialBackoff(
        async () => {
          attempts += 1;
          throw new Error("fatal-domain-error");
        },
        {
          maxRetries: 5,
          doNotRetry: (err) =>
            err instanceof Error && err.message.includes("fatal-domain-error"),
          sleep,
        },
      ),
    ).rejects.toThrow("fatal-domain-error");

    expect(attempts).toBe(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it("aborts immediately when AbortSignal is aborted during sleep", async () => {
    const controller = new AbortController();
    let attempts = 0;

    const promise = retryWithExponentialBackoff(
      async () => {
        attempts += 1;
        setTimeout(() => controller.abort(new Error("cancelled")), 10);
        throw new HttpError("rate limited", { status: 429 });
      },
      {
        maxRetries: 5,
        initialDelayMs: 10_000,
        jitter: false,
        signal: controller.signal,
      },
    );

    await expect(promise).rejects.toThrow("cancelled");
    expect(attempts).toBe(1);
  });

  it("validates retry options", async () => {
    for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(
        retryWithExponentialBackoff(async () => "ok", { maxRetries: bad }),
      ).rejects.toThrow(RangeError);
    }
    await expect(
      retryWithExponentialBackoff(async () => "ok", { initialDelayMs: -1 }),
    ).rejects.toThrow(RangeError);
    await expect(
      retryWithExponentialBackoff(async () => "ok", { maxDelayMs: -1 }),
    ).rejects.toThrow(RangeError);
    await expect(
      retryWithExponentialBackoff(async () => "ok", { exponentialBase: 0.5 }),
    ).rejects.toThrow(RangeError);
  });
});

describe("EmbeddingFunction retry methods and maxRetries option", () => {
  let warnSpy: jest.SpyInstance;

  beforeEach(() => {
    create.mockReset();
    warnSpy = jest.spyOn(console, "warn").mockImplementation(() => undefined);
  });

  afterEach(() => {
    warnSpy.mockRestore();
  });

  it("defaults maxRetries to DEFAULT_MAX_RETRIES and persists configured values in toJSON", () => {
    const defaultFn = new FlakyTextEmbedding();
    expect(defaultFn.maxRetries).toBe(DEFAULT_MAX_RETRIES);

    const customFn = new FlakyTextEmbedding({ maxRetries: 3 });
    expect(customFn.maxRetries).toBe(3);
    expect(customFn.toJSON()).toEqual({ maxRetries: 3 });

    expect(() => new FlakyTextEmbedding({ maxRetries: -2 })).toThrow(
      RangeError,
    );
  });

  it("retries source and query embeddings using configured maxRetries", async () => {
    const fn = new FlakyTextEmbedding({ failTimes: 2, maxRetries: 3 });
    const sleep = jest.fn(noopSleep);

    const vectors = await fn.computeSourceEmbeddingsWithRetry(["a", "b"], {
      sleep,
    });
    expect(vectors).toEqual([
      [0, 1],
      [1, 2],
    ]);
    expect(fn.attempts).toBe(3);
    expect(sleep).toHaveBeenCalledTimes(2);

    const queryFn = new FlakyTextEmbedding({ failTimes: 1, maxRetries: 2 });
    const queryVec = await queryFn.computeQueryEmbeddingsWithRetry("hello", {
      sleep: noopSleep,
    });
    expect(queryVec).toEqual([0, 1]);
    expect(queryFn.attempts).toBe(2);
  });

  it("never retries UntrustedEmbeddingFunction", async () => {
    const untrusted = new UntrustedEmbeddingFunction("custom", {}, [
      "is untrusted",
    ]);
    const sleep = jest.fn(noopSleep);

    await expect(
      untrusted.computeSourceEmbeddingsWithRetry(["a"], { sleep }),
    ).rejects.toThrow(UntrustedEmbeddingConfigError);
    await expect(
      untrusted.computeQueryEmbeddingsWithRetry("a", { sleep }),
    ).rejects.toThrow(UntrustedEmbeddingConfigError);
    expect(sleep).not.toHaveBeenCalled();
  });

  it("passes maxRetries through OpenAIEmbeddingFunction and retries 429 responses", async () => {
    getRegistry().setVar("openai_api_key", "sk-test");
    const func = new OpenAIEmbeddingFunction({
      apiKey: "$var:openai_api_key",
      model: "text-embedding-3-small",
      maxRetries: 2,
    });
    expect(func.maxRetries).toBe(2);
    expect(func.toJSON().maxRetries).toBe(2);

    create
      .mockRejectedValueOnce(new HttpError("rate limited", { status: 429 }))
      .mockResolvedValueOnce({ data: [{ embedding: [0.5, 0.25] }] });

    const result = await func.computeQueryEmbeddingsWithRetry("hello", {
      sleep: noopSleep,
    });
    expect(result).toEqual([0.5, 0.25]);
    expect(create).toHaveBeenCalledTimes(2);
  });

  it("works for subclasses that do not call resolveVariables", async () => {
    class MinimalEmbedding extends EmbeddingFunction<string> {
      attempts = 0;

      embeddingDataType() {
        return new Float32();
      }

      async computeSourceEmbeddings(data: string[]) {
        this.attempts += 1;
        if (this.attempts === 1) {
          throw new HttpError("rate limited", { status: 429 });
        }
        return data.map(() => [1, 2]);
      }
    }

    const fn = new MinimalEmbedding();
    expect(fn.maxRetries).toBe(DEFAULT_MAX_RETRIES);
    const out = await fn.computeSourceEmbeddingsWithRetry(["x"], {
      sleep: noopSleep,
    });
    expect(out).toEqual([[1, 2]]);
    expect(fn.attempts).toBe(2);
  });

  it("retries transient 429 errors end-to-end during createTable, add, and search", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const realSetTimeout = global.setTimeout;
    const setTimeoutSpy = jest
      .spyOn(global, "setTimeout")
      .mockImplementation(((cb: (...args: unknown[]) => void) =>
        realSetTimeout(cb, 0)) as typeof global.setTimeout);

    let sourceCalls = 0;
    let queryCalls = 0;

    class FlakyTableEmbedding extends TextEmbeddingFunction<FunctionOptions> {
      constructor(optionsRaw: Partial<FunctionOptions> = {}) {
        super();
        this.resolveVariables(optionsRaw);
      }

      ndims(): number {
        return 2;
      }

      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        return texts.map((text) => [text.length, 1]);
      }

      override async computeSourceEmbeddings(
        data: string[],
      ): Promise<number[][]> {
        sourceCalls += 1;
        if (sourceCalls === 1 || sourceCalls === 3) {
          throw new HttpError("rate limited", { status: 429 });
        }
        return this.generateEmbeddings(data);
      }

      override async computeQueryEmbeddings(data: string): Promise<number[]> {
        queryCalls += 1;
        if (queryCalls === 1) {
          throw new HttpError("rate limited", { status: 429 });
        }
        return [data.length, 1];
      }
    }

    getRegistry().reset();
    register("flaky-table-retry", { safeToRestore: true })(FlakyTableEmbedding);
    try {
      const func = new FlakyTableEmbedding({ maxRetries: 2 });
      const schema = LanceSchema({
        text: func.sourceField(),
        vector: func.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable("docs", [{ text: "hello" }], {
        schema,
      });
      await table.add([{ text: "world!" }]);

      const rows = await table.search("hello").limit(1).toArray();
      expect(rows).toHaveLength(1);
      expect(rows[0].text).toBe("hello");
      expect(sourceCalls).toBe(4);
      expect(queryCalls).toBe(2);
    } finally {
      setTimeoutSpy.mockRestore();
      getRegistry().reset();
      tmpDir.removeCallback();
    }
  });

  it("retries failed OpenAI source batches in place without replaying completed batches", async () => {
    getRegistry().setVar("test-key", "sk-test");
    let available = true;
    create.mockImplementation(async ({ input }: { input: string[] }) => {
      if (!available) {
        throw new HttpError("rate limit", { status: 429 });
      }
      available = false;
      return { data: input.map(() => ({ embedding: [1, 2] })) };
    });

    const fn = new OpenAIEmbeddingFunction({ apiKey: "$var:test-key" });
    const rows = Array.from({ length: 4096 }, (_, i) => `row ${i}`);
    let sleeps = 0;

    const vectors = await fn.computeSourceEmbeddingsWithRetry(rows, {
      sleep: async () => {
        sleeps += 1;
        available = true;
      },
    });

    expect(vectors).toHaveLength(4096);
    expect(sleeps).toBe(1);
    expect(create).toHaveBeenCalledTimes(3);
    expect(create.mock.calls.map(([arg]) => arg.input[0])).toEqual([
      "row 0",
      "row 2048",
      "row 2048",
    ]);
  });

  it("caps metadata-restored maxRetries at DEFAULT_MAX_RETRIES while allowing lower values", async () => {
    getRegistry().reset();
    getRegistry().setVar("test-key", "sk-test");
    const highMetadata = JSON.stringify([
      {
        name: "openai",
        sourceColumn: "text",
        vectorColumn: "vector",
        model: { apiKey: "$var:test-key", maxRetries: 1_000_000_000 },
      },
    ]);
    const highConfigs = await getRegistry().parseFunctions(
      new Map([["embedding_functions", highMetadata]]),
    );
    const highFn = highConfigs.values().next().value!.function;
    expect(highFn.maxRetries).toBe(DEFAULT_MAX_RETRIES);

    const throttle = new HttpError("quota exhausted", { status: 429 });
    const stop = new HttpError("test stop", { status: 401 });
    create.mockImplementation(async () => {
      throw create.mock.calls.length === 10 ? stop : throttle;
    });
    await expect(
      highFn.computeQueryEmbeddingsWithRetry("hello", { sleep: noopSleep }),
    ).rejects.toBe(throttle);
    expect(create).toHaveBeenCalledTimes(DEFAULT_MAX_RETRIES + 1);

    // Lower saved values (e.g. disabling retries with 0) are preserved.
    const zeroMetadata = JSON.stringify([
      {
        name: "openai",
        sourceColumn: "text",
        vectorColumn: "vector",
        model: { apiKey: "$var:test-key", maxRetries: 0 },
      },
    ]);
    const zeroConfigs = await getRegistry().parseFunctions(
      new Map([["embedding_functions", zeroMetadata]]),
    );
    const zeroFn = zeroConfigs.values().next().value!.function;
    expect(zeroFn.maxRetries).toBe(0);
    getRegistry().reset();
  });

  it("stops query embedding retries when query timeoutMs expires", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    let queryCalls = 0;

    class ThrottledQueryEmbedding extends TextEmbeddingFunction<FunctionOptions> {
      constructor(optionsRaw: Partial<FunctionOptions> = {}) {
        super();
        this.resolveVariables(optionsRaw);
      }

      ndims(): number {
        return 2;
      }

      async generateEmbeddings(texts: string[]): Promise<number[][]> {
        return texts.map(() => [1, 2]);
      }

      override async computeQueryEmbeddings(): Promise<number[]> {
        queryCalls += 1;
        throw new HttpError("rate limited", { status: 429 });
      }
    }

    getRegistry().reset();
    register("throttled-timeout-embedding", { safeToRestore: true })(
      ThrottledQueryEmbedding,
    );
    try {
      const func = new ThrottledQueryEmbedding({ maxRetries: 5 });
      const schema = LanceSchema({
        text: func.sourceField(),
        vector: func.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const table = await db.createTable("docs", [{ text: "hello" }], {
        schema,
      });

      await expect(
        table.search("hello").toArray({ timeoutMs: 25 }),
      ).rejects.toThrow(/timeout/i);
      const callsAtTimeout = queryCalls;
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(queryCalls).toBe(callsAtTimeout);
    } finally {
      getRegistry().reset();
      tmpDir.removeCallback();
    }
  });
});

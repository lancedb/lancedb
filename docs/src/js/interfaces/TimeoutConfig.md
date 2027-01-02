[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / TimeoutConfig

# Interface: TimeoutConfig

Timeout configuration for the Enterprise HTTP client.

For example, `{ timeout: 3, overallTimeout: 8 }` allows up to 3 seconds
per attempt and 8 seconds in total, including backoff.

## Properties

### connectTimeout?

```ts
optional connectTimeout: number;
```

The timeout for establishing a connection in seconds. Default is 120
seconds (2 minutes). This can also be set via the environment variable
`LANCE_CLIENT_CONNECT_TIMEOUT`, as an integer number of seconds.

***

### overallTimeout?

```ts
optional overallTimeout: number;
```

Total time in seconds for a retryable Enterprise HTTP request, including
all attempts, backoff delays, and reading the response. Each page of a
table listing, for example, gets its own time limit. By default there
is no overall timeout. You can also set `LANCE_CLIENT_OVERALL_TIMEOUT`
in whole seconds.

***

### poolIdleTimeout?

```ts
optional poolIdleTimeout: number;
```

How long idle connections stay in the pool, in seconds. The default is
300 seconds for Enterprise requests and 30 seconds for presigned
object-store requests. A configured value applies to both pools. The
`LANCE_CLIENT_CONNECTION_TIMEOUT` environment variable accepts a value
in whole seconds.

***

### readTimeout?

```ts
optional readTimeout: number;
```

The timeout for reading data from the server in seconds. Default is 300
seconds (5 minutes). This can also be set via the environment variable
`LANCE_CLIENT_READ_TIMEOUT`, as an integer number of seconds.

This also applies while waiting for response headers during an upload.
A large or slowly produced request body (for example, when creating a
table) may need a longer timeout even if data is still being uploaded.

***

### timeout?

```ts
optional timeout: number;
```

The timeout for one HTTP attempt in seconds, including connection,
send, and read time. Each retry gets a fresh timeout, subject to
`overallTimeout`. By default, there is no per-attempt timeout.
This can also be set via the environment variable `LANCE_CLIENT_TIMEOUT`,
as an integer number of seconds.

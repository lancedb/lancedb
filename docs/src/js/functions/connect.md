[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / connect

# Function: connect()

## connect(uri, options, session, headerProvider)

```ts
function connect(
   uri,
   options?,
   session?,
   headerProvider?): Promise<Connection>
```

Connect to a LanceDB instance at the given URI.

Accepted formats:

- `/path/to/database` - database on the local file system
- `s3://bucket/path/to/database` or `gs://bucket/path/to/database` - database on cloud storage
- `db://host:port` - LanceDB Enterprise or LanceDB Cloud (legacy) database

### Parameters

* **uri**: `string`
    The uri of the database. If the database uri starts
    with `db://` then it connects to LanceDB Enterprise or LanceDB Cloud (legacy).

* **options?**: `Partial`&lt;[`ConnectionOptions`](../interfaces/ConnectionOptions.md)&gt;
    The options to use when connecting to the database

* **session?**: [`Session`](../classes/Session.md)

* **headerProvider?**: [`HeaderProvider`](../classes/HeaderProvider.md) \| () => `Record`&lt;`string`, `string`&gt; \| () => `Promise`&lt;`Record`&lt;`string`, `string`&gt;&gt;

### Returns

`Promise`&lt;[`Connection`](../classes/Connection.md)&gt;

### See

[ConnectionOptions](../interfaces/ConnectionOptions.md) for more details on the URI format.

### Examples

```ts
const conn = await connect("/path/to/database");
```

```ts
const conn = await connect(
  "s3://bucket/path/to/database",
  {storageOptions: {timeout: "60s"}
});
```

Using with a header provider for per-request authentication:
```ts
const provider = new StaticHeaderProvider({
  "X-API-Key": "my-key"
});
const conn = await connect("db://host:port", options, provider);
```

## connect(uri, options, headerProvider)

```ts
function connect(
   uri,
   options,
   headerProvider): Promise<Connection>
```

Connect to LanceDB Enterprise with a header provider, which is called for
every request.

### Parameters

* **uri**: `string`

* **options**: `undefined` \| `Partial`&lt;[`ConnectionOptions`](../interfaces/ConnectionOptions.md)&gt;

* **headerProvider**: `undefined` \| [`HeaderProvider`](../classes/HeaderProvider.md) \| () => `Record`&lt;`string`, `string`&gt; \| () => `Promise`&lt;`Record`&lt;`string`, `string`&gt;&gt;

### Returns

`Promise`&lt;[`Connection`](../classes/Connection.md)&gt;

## connect(uri, session, headerProvider)

```ts
function connect(
   uri,
   session,
   headerProvider?): Promise<Connection>
```

### Parameters

* **uri**: `string`

* **session**: [`Session`](../classes/Session.md)

* **headerProvider?**: [`HeaderProvider`](../classes/HeaderProvider.md) \| () => `Record`&lt;`string`, `string`&gt; \| () => `Promise`&lt;`Record`&lt;`string`, `string`&gt;&gt;

### Returns

`Promise`&lt;[`Connection`](../classes/Connection.md)&gt;

## connect(options)

```ts
function connect(options): Promise<Connection>
```

Connect to a LanceDB instance at the given URI.

Accepted formats:

- `/path/to/database` - database on the local file system
- `s3://bucket/path/to/database` or `gs://bucket/path/to/database` - database on cloud storage
- `db://host:port` - LanceDB Enterprise or LanceDB Cloud (legacy) database

### Parameters

* **options**: `Partial`&lt;[`ConnectionOptions`](../interfaces/ConnectionOptions.md)&gt; & `object`
    The options to use when connecting to the database

### Returns

`Promise`&lt;[`Connection`](../classes/Connection.md)&gt;

### See

[ConnectionOptions](../interfaces/ConnectionOptions.md) for more details on the URI format.

### Examples

```ts
const conn = await connect({
  uri: "/path/to/database",
  storageOptions: {timeout: "60s"}
});
```

```ts
const session = Session.default();
const conn = await connect({
  uri: "/path/to/database",
  session: session
});
```

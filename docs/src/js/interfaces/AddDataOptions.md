[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / AddDataOptions

# Interface: AddDataOptions

Options for adding data to a table.

## Properties

### allowExternalBlobOutsideBases?

```ts
optional allowExternalBlobOutsideBases: boolean;
```

Whether blob URIs outside registered external bases may be written.

Defaults to `false`. This option is supported only in LanceDB Embedded;
LanceDB Enterprise returns an error when it is enabled. An enabled write
stores the absolute URI reference without registering a base or copying
the external object into the database. The object must remain accessible
when the blob is read later.

***

### mode

```ts
mode: "append" | "overwrite";
```

If "append" (the default) then the new data will be added to the table

If "overwrite" then the new data will replace the existing data in the table.
Data without rows empties the table: `[]` keeps the table's schema, and an
Arrow table brings its own.

***

### progress()

```ts
progress: (progress) => void;
```

Optional callback invoked periodically with write progress.

The callback is fired once per batch written and once more with
`done: true` when the write completes. Calls are dispatched
asynchronously to the JS event loop and never block the write — a slow
callback will queue events rather than back-pressure the writer.

If a callback throws or returns a rejected promise, the error is logged
with `console.warn`. The write neither awaits the callback nor fails
because of it.

#### Parameters

* **progress**: [`WriteProgress`](WriteProgress.md)

#### Returns

`void`

#### Example

```ts
await table.add(data, {
  progress: (p) => {
    console.log(`${p.outputRows}/${p.totalRows ?? "?"} rows`);
  },
});
```

***

### retries?

```ts
optional retries: number;
```

Override the remote retry budget for this call (0 to 255). Zero disables
retries, including multipart parts. Ambiguous commits are never replayed.
Ignored by LanceDB Embedded.

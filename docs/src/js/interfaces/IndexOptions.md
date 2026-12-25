[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / IndexOptions

# Interface: IndexOptions

## Properties

### config?

```ts
optional config: Index;
```

Advanced index configuration

This option allows you to specify a specific index to create and also
allows you to pass in configuration for training the index.

See the static methods on Index for details on the various index types.

If this is not supplied then column data type(s) and column statistics
will be used to determine the most useful kind of index to create.

***

### existOk?

```ts
optional existOk: boolean;
```

Preserve an existing index with the requested or derived name.

If an index with the same name already exists, `createIndex` succeeds
without changing it, even when the new request has a different
configuration. This takes precedence over `replace` and keeps the existing
definition and build. A skipped creation does not rebuild the index or add
a table version, so it is safe to call repeatedly.

The name is [IndexOptions.name](IndexOptions.md#name) when set, and otherwise derived from
the column, as in `${column}_idx`. An index on the same column under a
different name is not matched.

LanceDB Enterprise needs a server that supports this option. Without
`existOk` the behavior is unchanged.

The default is false

***

### name?

```ts
optional name: string;
```

Optional custom name for the index.

If not provided, a default name will be generated based on the column name.
Existing and generated names remain addressable through index operations,
except that remote tables reject empty names, `.` and `..` to prevent URL
path normalization. Existing `.` or `..` indices on managed tables require
server-side cleanup, or a native connection with direct dataset access.

***

### progress()?

```ts
optional progress: (event) => void;
```

Callback for LanceDB Embedded index builds.

Each stage of the build reports a `start` event, `progress` events, and a
`complete` event. Counts and units that are not known are unset. Updates
and completion keep the stage's known total and unit, and completion
includes the most recently reported count.

The build waits for the callback to return on each event, so every event
arrives before `createIndex` resolves, or before the job from
`createIndexAsync` finishes waiting. If the callback returns a promise,
the build does not wait for it to settle. With this option set,
`createIndexAsync` keeps the Node.js event loop alive until the build
ends.

When you build an index from a worker thread with this option set, keep
the worker alive until the build finishes. If the worker is terminated
while an event is waiting to be delivered, the build may never finish.

If the callback throws or returns a rejected promise, the error is logged
with `console.warn` and the build continues.

LanceDB Enterprise tables reject this option. To track an Enterprise
build, use [Table.createIndexAsync](../classes/Table.md#createindexasync) and wait on its job.

#### Parameters

* **event**: [`IndexBuildProgressEvent`](IndexBuildProgressEvent.md)

#### Returns

`void`

#### Example

```ts
await table.createIndex("vector", {
  config: Index.ivfPq(),
  progress: (event) => console.log(event.stage, event.event, event.completed, event.total),
});
```

***

### replace?

```ts
optional replace: boolean;
```

Whether to replace the existing index

If this is false, and another index already exists on the same columns
and the same name, then an error will be returned.  This is true even if
that index is out of date.

The default is true

[IndexOptions.existOk](IndexOptions.md#existok) takes precedence over this option.

***

### train?

```ts
optional train: boolean;
```

Whether to train the index with existing data.

If true (default), the index will be trained with existing data in the table.
If false, the index will be created empty and populated as new data is added.

Note: This option is only supported for scalar indices. Vector indices always train.

***

### waitTimeoutSeconds?

```ts
optional waitTimeoutSeconds: number;
```

Timeout in seconds to wait for index creation to complete.

Only applies to LanceDB Enterprise tables, which build the index in the
background.
If not specified, `createIndex` returns once the build is scheduled.
LanceDB Embedded tables always build the index before `createIndex` returns.

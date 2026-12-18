[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / StagedWrite

# Class: StagedWrite

A resumable append or overwrite created by [Table.beginWrite](Table.md#beginwrite).
Share the ID with workers that can reopen the same table and branch.
Dropping a handle leaves the write available to other processes.

## Accessors

### id

```ts
get id(): string
```

The opaque identifier to pass to [Table.openWrite](Table.md#openwrite).

#### Returns

`string`

## Methods

### abort()

```ts
abort(): Promise<void>
```

Discard the staged write. Repeating an abort is safe. Current Enterprise
servers leave the unreferenced data files of aborted overwrites for storage
cleanup.

#### Returns

`Promise`&lt;`void`&gt;

***

### add()

```ts
add(data, options?): Promise<void>
```

Stage rows without publishing a version. Empty input is a no-op.
Use a nonempty idempotency key for each task and reuse it for the same
data, order, and batching on retry. Enterprise uses byte-based chunking
with the configured byte limit. If changed input produces fewer parts,
the original trailing parts remain staged.

On LanceDB Enterprise, this method rejects non-empty overwrite input
with top-level schema metadata before uploading any parts. Field and
nested field metadata are supported.

#### Parameters

* **data**: [`Data`](../type-aliases/Data.md)

* **options?**

* **options.idempotencyKey?**: `string`

#### Returns

`Promise`&lt;`void`&gt;

***

### commit()

```ts
commit(): Promise<AddResult>
```

Publish one version and return its number in an AddResult.
A write with no staged rows fails. Inspect the table if a completion
error reports an unknown outcome. On Embedded, a retry of a confirmed
commit returns the published version and resumes cleanup.

#### Returns

`Promise`&lt;[`AddResult`](../interfaces/AddResult.md)&gt;

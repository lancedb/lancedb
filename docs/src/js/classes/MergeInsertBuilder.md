[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / MergeInsertBuilder

# Class: MergeInsertBuilder

A builder used to create and run a merge insert operation

## Constructors

### new MergeInsertBuilder()

```ts
new MergeInsertBuilder(
   native,
   schema,
   schemaBytes?): MergeInsertBuilder
```

Construct a MergeInsertBuilder. __Internal use only.__

#### Parameters

* **native**: `NativeMergeInsertBuilder`

* **schema**: `undefined` \| `Schema`&lt;`any`&gt; \| `Promise`&lt;`Schema`&lt;`any`&gt;&gt;

* **schemaBytes?**: `Promise`&lt;`Buffer`&gt;

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

## Methods

### execute()

```ts
execute(data, execOptions?): Promise<MergeResult>
```

Executes the merge insert operation

#### Parameters

* **data**: [`Data`](../type-aliases/Data.md)

* **execOptions?**: `Partial`&lt;[`WriteExecutionOptions`](../interfaces/WriteExecutionOptions.md)&gt;

#### Returns

`Promise`&lt;[`MergeResult`](../interfaces/MergeResult.md)&gt;

the merge result

***

### sourceCollectThresholdBytes()

```ts
sourceCollectThresholdBytes(bytes): MergeInsertBuilder
```

Override the non-rescannable merge source collection threshold in bytes.

Defaults to the connection's `sourceCollectThresholdBytes` (64 MiB).

#### Parameters

* **bytes**: `number`
    Maximum number of array memory bytes to collect before
    falling back to Lance's streaming replay path.

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### useIndex()

```ts
useIndex(useIndex): MergeInsertBuilder
```

Controls the join and write strategy for the merge operation.

When `true` (the default), the operation can use scalar indexes on the join
keys when the operation supports the indexed path and all join keys have
usable indexes. When a partial-column update actually takes this path, it
patches the supplied non-key columns, rewriting those columns for every row
in each fragment containing a match.

An indexed partial update preserves index coverage on the join keys, but indexes
on the rewritten non-key columns, including vector indexes, lose coverage in the
patched fragments. Newly written rows, including inserted rows and full-row
replacements, are not covered by existing indexes until the indexes are
optimized.

When `false`, the operation performs a full-scan join and rewrites matched rows
by deleting and appending them. This can also happen with `true`, for example
when a join key lacks a usable index or a partial-column update includes a
blob column. Any full-scan plan can materialize the entire target table on the
hash-join build side and exhaust the server on large tables. The default flag
alone is not a memory safeguard. Do not treat `false` as a general-purpose
row-rewrite switch.

See [Lance merge insert write modes](https://docs.rs/lance/latest/lance/dataset/write/merge_insert/enum.MergeInsertWriteMode.html)
for the tradeoffs between rewriting rows and rewriting columns.

#### Parameters

* **useIndex**: `boolean`
    Whether to allow index use for the merge. Defaults to `true`.

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### useRTE()

```ts
useRTE(enable): MergeInsertBuilder
```

Control RTE routing for this merge.

By default (unset), a `mergeInsert` on a table with an RTE write spec is
routed through Lance's MemWAL shard writer, and a table without one uses the
standard path.

#### Parameters

* **enable**: `boolean`
    `true` forces RTE routing and errors if the table has no
    RTE write spec. `false` forces the standard write path even when a spec is set.

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### validateSingleShard()

```ts
validateSingleShard(validateSingleShard): MergeInsertBuilder
```

Controls how an LSM merge checks that its input targets a single shard.

When a table has an RTE write spec, every row in a `mergeInsert` call must
route to the same shard. When `true` (the default), every row is inspected
to verify this. When `false`, only the first row is inspected and the
shard it routes to is used for the whole input — a faster path for callers
that have already pre-sharded their input. Has no effect on tables without
an RTE write spec.

#### Parameters

* **validateSingleShard**: `boolean`
    Whether to check every row routes to one shard. Defaults to `true`.

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### whenMatchedUpdateAll()

```ts
whenMatchedUpdateAll(options?): MergeInsertBuilder
```

Rows that exist in both the source table (new data) and
the target table (old data) will be updated, replacing
the old row with the corresponding matching row.

If there are multiple matches then the behavior is undefined.
Currently this causes multiple copies of the row to be created
but that behavior is subject to change.

An optional condition may be specified.  If it is, then only
matched rows that satisfy the condition will be updated.  Any
rows that do not satisfy the condition will be left as they
are.  Failing to satisfy the condition does not cause a
"matched row" to become a "not matched" row.

The condition should be an SQL string.  Use the prefix
target. to refer to rows in the target table (old data)
and the prefix source. to refer to rows in the source
table (new data).

For example, "target.last_update < source.last_update"

#### Parameters

* **options?**

* **options.where?**: `string`

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### whenNotMatchedBySourceDelete()

```ts
whenNotMatchedBySourceDelete(options?): MergeInsertBuilder
```

Rows that exist only in the target table (old data) will be
deleted.  An optional condition can be provided to limit what
data is deleted.

#### Parameters

* **options?**

* **options.where?**: `string`
    An optional condition to limit what data is deleted

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### whenNotMatchedInsertAll()

```ts
whenNotMatchedInsertAll(): MergeInsertBuilder
```

Rows that exist only in the source table (new data) should
be inserted into the target table.

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

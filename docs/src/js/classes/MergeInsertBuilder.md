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

### useIndex()

```ts
useIndex(useIndex): MergeInsertBuilder
```

Allow the join to use scalar indexes on its keys when supported.
With `false`, the join can require scanning the entire target.
Use [writeMode](MergeInsertBuilder.md#writemode) to choose how the rows are written.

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

* **options.where?**: `string` \| [`Expr`](Expr.md)
    An optional condition to limit what data is deleted,
    as an SQL string or an expression built with [col](../functions/col.md)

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

***

### writeMode()

```ts
writeMode(mode): MergeInsertBuilder
```

Choose how matched rows are written. The default is `"auto"`.

`"rewrite_rows"` writes complete rows into new fragments.
For partial updates, supplied columns must match the target types,
including nested field nullability.
`"rewrite_columns"` patches non-key columns for matched partial updates
and preserves existing join-key scalar index coverage. It requires a
source that supplies a non-key column and omits a target column or, in
LanceDB Embedded, fields within a struct. Insert and delete arms and
sources containing blob columns are rejected.
Explicit rewrites require a supporting Enterprise server and a base-table write.

#### Parameters

* **mode**: `"auto"` \| `"rewrite_rows"` \| `"rewrite_columns"`

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

#### Example

```ts
await table.mergeInsert("id").whenMatchedUpdateAll()
  .writeMode("rewrite_columns").execute([{ id: 7, status: "reviewed" }]);
```

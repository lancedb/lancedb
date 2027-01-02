[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / Table

# Class: `abstract` Table

A Table is a collection of Records in a LanceDB Database.

A Table object is expected to be long lived and reused for multiple operations.
Table objects will cache a certain amount of index data in memory.  This cache
will be freed when the Table is garbage collected.  To eagerly free the cache you
can call the `close` method.  Once the Table is closed, it cannot be used for any
further operations.

Tables are created using the methods [Connection#createTable](Connection.md#createtable)
and [Connection#createEmptyTable](Connection.md#createemptytable). Existing tables are opened
using [Connection#openTable](Connection.md#opentable).

Closing a table is optional.  It not closed, it will be closed when it is garbage
collected.

## Accessors

### name

```ts
get abstract name(): string
```

Returns the name of the table

#### Returns

`string`

## Methods

### add()

```ts
abstract add(data, options?): Promise<AddResult>
```

Insert records into this Table.

#### Parameters

* **data**: [`Data`](../type-aliases/Data.md)
    Records to be inserted into the Table

* **options?**: `Partial`&lt;[`AddDataOptions`](../interfaces/AddDataOptions.md)&gt;

#### Returns

`Promise`&lt;[`AddResult`](../interfaces/AddResult.md)&gt;

A promise that resolves to an object
containing the new version number of the table

***

### addBases()

```ts
addBases(_bases): Promise<void>
```

Register additional storage bases on the latest version of an Embedded table.
A URI string registers a non-root base with no name.

#### Parameters

* **\_bases**: `string` \| [`BasePath`](../interfaces/BasePath.md) \| (`string` \| [`BasePath`](../interfaces/BasePath.md))[]

#### Returns

`Promise`&lt;`void`&gt;

#### Example

```typescript
await table.addBases("s3://bucket/media/");
```

***

### addColumns()

```ts
abstract addColumns(newColumnTransforms): Promise<AddColumnsResult>
```

Add new columns with defined values.

LanceDB Embedded computed-column declaration and refresh require a source
build with the `experimental-functions` Cargo feature. Published packages
disable it; LanceDB Enterprise operations remain available.

The `{ computed }` form stores the expression rather than evaluating it
now: the column is committed with no values, and rows get them from
[Table#refreshColumn](Table.md#refreshcolumn). Declaring one therefore costs the same on a
large table as on an empty one.

A refresh also recomputes the rows whose inputs changed since they were
computed, so a mutated input is reflected by the next refresh. While a
declaration reads a column, that column cannot be renamed, retyped or
dropped.

In LanceDB Enterprise the expression is planned by the
server, and the refresh runs as a server job -- see
[Table#refreshColumnAsync](Table.md#refreshcolumnasync).

#### Parameters

* **newColumnTransforms**:
    \| [`SchemaLike`](../type-aliases/SchemaLike.md)
    \| [`FieldLike`](../type-aliases/FieldLike.md)
    \| [`FieldLike`](../type-aliases/FieldLike.md)[]
    \| [`TableLike`](../type-aliases/TableLike.md)
    \| [`AddColumnsSql`](../interfaces/AddColumnsSql.md)[]
    \| `object`
    Either:
    - An array of objects with column names and SQL expressions to calculate values
    - A single Arrow Field defining one column with its data type (column will be initialized with null values)
    - An array of Arrow Fields defining columns with their data types (columns will be initialized with null values)
    - An Arrow Schema defining columns with their data types (columns will be initialized with null values)
    - An Arrow Table containing only new columns, with one value per live row
    in storage scan order (LanceDB Embedded only). Keep the table unchanged
    between computing the values and adding them.
    - `{ computed }`, declaring columns defined by a SQL expression whose type and inputs are derived from it;
    with `outputGroup: true` they form one output group, such as the fields of one
    struct-returning call, and refreshing any of them fills all of them in one commit
    (LanceDB Embedded with `experimental-functions` only; Enterprise does not support it yet)

#### Returns

`Promise`&lt;[`AddColumnsResult`](../interfaces/AddColumnsResult.md)&gt;

A promise that resolves to an object
containing the new version number of the table after adding the columns.

#### Example

```ts
// Given two live rows, attach their precomputed scores:
await table.addColumns(arrow.tableFromArrays({ score: new Float32Array([0.7, 0.9]) }));
await table.addColumns({ computed: [{ name: "doubled", valueSql: "x * 2" }] });
const { rowsFilled } = await table.refreshColumn("doubled");
```

***

### alterColumns()

```ts
abstract alterColumns(columnAlterations): Promise<AlterColumnsResult>
```

Alter the name or nullability of columns.

Local tables reject renaming source or vector columns referenced by
`embedding_functions` schema metadata, preserving the embedding binding.

#### Parameters

* **columnAlterations**: [`ColumnAlteration`](../interfaces/ColumnAlteration.md)[]
    One or more alterations to
    apply to columns.

#### Returns

`Promise`&lt;[`AlterColumnsResult`](../interfaces/AlterColumnsResult.md)&gt;

A promise that resolves to an object
containing the new version number of the table after altering the columns.

***

### beginWrite()

```ts
beginWrite(_mode): Promise<StagedWrite>
```

Start a staged append or overwrite on this writable table and branch.
Share the write ID with workers and commit once after their adds finish.
Enterprise requires a server with multipart write support.

#### Parameters

* **\_mode**: `"append"` \| `"overwrite"` = `"append"`

#### Returns

`Promise`&lt;[`StagedWrite`](StagedWrite.md)&gt;

#### Example

```ts
const write = await table.beginWrite("append");
const worker = await workerTable.openWrite(write.id);
await worker.add([{ id: 42 }], { idempotencyKey: "task-1" });
const { version } = await write.commit();
```

***

### blobColumns()

```ts
abstract blobColumns(): Promise<string[]>
```

Blob v2 columns addressable by row ID, including struct-nested dotted paths.
Blobs inside lists are omitted because a row ID does not identify an element.

#### Returns

`Promise`&lt;`string`[]&gt;

***

### branches()

```ts
abstract branches(): Promise<Branches>
```

Get the branch manager for this table.

Branches are isolated, writable lines of history forked from another
branch (or version). Writes on a branch do not affect `main`.

#### Returns

`Promise`&lt;[`Branches`](Branches.md)&gt;

***

### checkout()

```ts
abstract checkout(version): Promise<void>
```

Checks out a specific version of the table _This is an in-place operation._

This allows viewing previous versions of the table. If you wish to
keep writing to the dataset starting from an old version, then use
the `restore` function.

Calling this method will set the table into time-travel mode. If you
wish to return to standard mode, call `checkoutLatest`.

Any operation that modifies the table fails while the handle is checked
out, including when a concurrent `checkout()` lands before a mutation
captures its snapshot. Call `checkoutLatest()` before retrying on the same
handle, or open a separate table handle with `db.openTable(...)` for time
travel alongside writes.

In LanceDB Embedded, a tag can select a read-only snapshot on another branch.
`checkoutLatest()` returns to this handle's original branch. Restoring a
snapshot from another branch is rejected before writing. Use
[Branches.checkout](Branches.md#checkout) to open that branch before restoring its tag.

A `Date` selects the highest retained version on this handle's current
branch whose reported commit time is at or before the cutoff. A `Date` has
millisecond precision and commit times can be finer, so the cutoff includes
the whole millisecond. This means a timestamp from `listVersions()` selects
its own version. It also means a commit later in the same millisecond
qualifies, and the highest such version wins. To read the same snapshot
again, record `currentBranch()` and `version()` after checkout and pass them
to [Connection#openTable](Connection.md#opentable) as
`{ branch: branch ?? undefined, version }`.

#### Parameters

* **version**: `string` \| `number` \| `Date`
    The version to check out: a version
    number, a tag, or a timestamp

#### Returns

`Promise`&lt;`void`&gt;

#### Throws

If `version` is an invalid `Date`, or no retained version exists at
or before it

#### Example

```typescript
import * as lancedb from "@lancedb/lancedb"
const db = await lancedb.connect("./.lancedb");
const table = await db.createTable("my_table", [
  { vector: [1.1, 0.9], type: "vector" },
]);

console.log(await table.version()); // 1
console.log(table.display());
await table.add([{ vector: [0.5, 0.2], type: "vector" }]);
await table.checkout(1);
console.log(await table.version()); // 1

// Pin the table to the version that is current at this moment
await table.checkoutLatest();
const cutoff = new Date();
await table.checkout(cutoff);
```

***

### checkoutLatest()

```ts
abstract checkoutLatest(): Promise<void>
```

Checkout the latest version of the table. _This is an in-place operation._

The table will be set back into standard mode, and will track the latest
version of the table.

In LanceDB Embedded, if the table was dropped and created again at the same
path, the handle can move to the new table, whose version can be lower. It
can also miss the new table, because this compares commit times. Open the
table again before writing to it.

#### Returns

`Promise`&lt;`void`&gt;

***

### checkpointRTE()

```ts
abstract checkpointRTE(): Promise<void>
```

Converge this table's RTE write path into its base table.

This operation is available on LanceDB Enterprise tables only.

Freezes once, then triggers compaction and polls until the SSTables that existed
at the start is gone. The target set is fixed at the start, so
SSTables created *during* the checkpoint are ignored — that is what
lets it terminate under write load, and what makes it best-effort: it
converges the fresh tier as of some instant. Idempotent, abandonable at
any point, and safe to run on a cadence.

There is no liveness bound — the compactor pool is shared across tables,
so a checkpoint queued behind unrelated work looks exactly like one that
is merging. The caller owns the deadline.

#### Returns

`Promise`&lt;`void`&gt;

#### Example

```ts
const before = await table.getRTEStats();
await table.checkpointRTE();
const after = await table.getRTEStats();
```

***

### cleanupAsync()

```ts
cleanupAsync(_options?): Promise<Job<CleanupResult>>
```

Submit durable remote cleanup through SQL VACUUM and return after acceptance.
Requires table Ownership and parent Usage. Retention inherits from the table
then deployment when omitted. Local/historical handles are unsupported.
Before submission, disable/drain automatic cleanup and prevent other cleanup,
tag/branch publication and restore until completion, including direct clients.
Coordination is not enforced by the server. Cancellation cannot undo deletion
or prove storage I/O stopped. Preview is available without deletion.
Wait timeout leaves work running; save the ID and reopen with db.openJob().

#### Parameters

* **\_options?**: [`CleanupOptions`](../interfaces/CleanupOptions.md)

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;[`CleanupResult`](../interfaces/CleanupResult.md)&gt;&gt;

#### Example

```ts
const job = await table.cleanupAsync({ minAgeSeconds: 604800 });
const result = await job.wait({ timeoutMs: 600000 });
```

***

### close()

```ts
abstract close(): void
```

Close the table, releasing any underlying resources.

It is safe to call this method multiple times.

Calls that are still running finish normally, and the resources are released
after the last of them. Any attempt to use the table after it is closed will
result in an error.

#### Returns

`void`

***

### closeRTEWriters()

```ts
abstract closeRTEWriters(): Promise<void>
```

Drain and close any cached RTE shard writers held for this table.

When an [RTEWriteSpec](../interfaces/RTEWriteSpec.md) is installed, `mergeInsert` opens RTE
shard writers and caches them for reuse across calls. This closes them,
flushing pending data; writers reopen lazily on the next `mergeInsert`.
It is a no-op when no writers are cached.

#### Returns

`Promise`&lt;`void`&gt;

***

### compactAsync()

```ts
compactAsync(_options?): Promise<Job<CompactionResult>>
```

Submit remote compaction and return its durable job after acceptance.

Uses SQL OPTIMIZE, inheriting branch and namespace from this table. Requires
a compatible remote server and table Ownership plus parent Usage. Local and
historical-version handles are unsupported. Existing optimize() behavior is unchanged.
Waiting tracks the rewrite itself and returns actual row/file statistics.
Missing result payloads are errors; older workers can omit file counts.
Status, progress, events and cancellation reuse the generic HTTP job APIs.
Reopen with db.openJob<CompactionResult>(job.id!). A wait timeout does not cancel work.

#### Parameters

* **\_options?**: [`CompactionOptions`](../interfaces/CompactionOptions.md)

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;[`CompactionResult`](../interfaces/CompactionResult.md)&gt;&gt;

#### Example

```ts
const job = await table.compactAsync({ targetRowsPerFragment: 1000 });
const result = await job.wait();
console.log(result.rowsSucceeded, result.fragmentsRemoved);
```

***

### compactRTE()

```ts
abstract compactRTE(): Promise<void>
```

Trigger a background SSTable compaction pass per table shard.

This operation is available on LanceDB Enterprise tables only.

Returns once the passes are *dispatched*, not once they finish — watch
[Table#getRTEStats](Table.md#getrtestats) for progress, or use
[Table#checkpointRTE](Table.md#checkpointrte) to wait for convergence.

#### Returns

`Promise`&lt;`void`&gt;

***

### countRows()

```ts
abstract countRows(filter?, options?): Promise<number>
```

Count the total number of rows in the dataset.

On a namespace connection with QueryTable pushdown, the count runs
on the namespace server: it uses the scalar `count_table_rows`
operation on the selected snapshot, falling back to a bounded
QueryTable count projecting only the narrowest fixed-width scalar
column (at most 32 bytes) when the server does not implement the
scalar operation, so the fallback response does not scale with
payload width. When the schema has no eligible bounded column
(for example only a binary payload or an embedding vector), the
fallback projects the `_rowid` system column instead, whose
fixed 8-byte width is independent of user column types, so the
count still succeeds without transferring payloads.
Authorization failures never fall back: they propagate.

`options` control whether the filter uses scalar indexes, as
`Query.useScalarIndex` and `Query.ignoredScalarIndices` do for a query. A count
with `useScalarIndex: false` or a non-empty `ignoredScalarIndices` runs
locally rather than on a namespace server. Enterprise
tables send them with the request; a LanceDB Enterprise server that does
not support them ignores them and uses every eligible scalar index.

#### Parameters

* **filter?**: `string`

* **options?**: [`CountRowsOptions`](../interfaces/CountRowsOptions.md)

#### Returns

`Promise`&lt;`number`&gt;

#### Example

```ts
const count = await table.countRows("ts < 1700000000", {
  useScalarIndex: false,
});
```

***

### createIndex()

```ts
abstract createIndex(column, options?): Promise<void>
```

Create an index to speed up queries.

Indices can be created on vector columns or scalar columns.
Indices on vector columns will speed up vector searches.
Indices on scalar columns will speed up filtering (in both
vector and non-vector searches)

The index name defaults to `${column}_idx`. Set [IndexOptions.name](../interfaces/IndexOptions.md#name)
to use a custom name.
See [IndexOptions.name](../interfaces/IndexOptions.md#name) for legacy-name cleanup guidance.

Set [IndexOptions.existOk](../interfaces/IndexOptions.md#existok) to keep an existing index with the same
name instead of replacing it. A skipped creation does not rebuild the index
or add a table version.

On LanceDB Embedded tables the index is built before the returned promise
resolves. On LanceDB Enterprise tables it resolves once the build is
scheduled. Until the build finishes, a vector index may be missing from
[Table.listIndices](Table.md#listindices), a scalar or FTS index may be listed with 0
indexed rows, and queries won't use the index. To wait until the index is
ready, set [IndexOptions.waitTimeoutSeconds](../interfaces/IndexOptions.md#waittimeoutseconds), call
[Table.waitForIndex](Table.md#waitforindex), or use [Table.createIndexAsync](Table.md#createindexasync) and wait
on its job when the server returned a job ID.

`waitTimeoutSeconds` waits for the submitted build when the server returns
a job ID. On older servers that don't return one, it falls back to polling
the index by name. [Table.waitForIndex](Table.md#waitforindex) always waits by name. When
replacing an existing index, those name-based waits may return before the
new build finishes because the old index can still match.
`createIndexAsync` can track a specific build only when the server returned
a job ID; otherwise it returns an already-complete job and callers must
use [Table.waitForIndex](Table.md#waitforindex) for that build.

#### Parameters

* **column**: `string`

* **options?**: `Partial`&lt;[`IndexOptions`](../interfaces/IndexOptions.md)&gt;

#### Returns

`Promise`&lt;`void`&gt;

#### Examples

```ts
// If the column has a vector (fixed size list) data type then
// an IvfPq vector index will be created. A multivector column gets one
// with cosine distance, and a binary (uint8) vector column gets an
// IvfFlat index with hamming distance.
const table = await conn.openTable("my_table");
await table.createIndex("vector");
```

```ts
// For advanced control over vector index creation you can specify
// the index type and options.
const table = await conn.openTable("my_table");
await table.createIndex("vector", {
  config: lancedb.Index.ivfPq({
    numPartitions: 128,
    numSubVectors: 16,
  }),
});
```

```ts
// Or size the partitions by row count instead of choosing how many.
await table.createIndex("vector", {
  config: lancedb.Index.ivfPq({ targetPartitionSize: 4096 }),
});
```

```ts
// Or create a Scalar index
await table.createIndex("my_float_col");
```

***

### createIndexAsync()

```ts
abstract createIndexAsync(column, options?): Promise<Job<void>>
```

Create an index, returning a handle to the indexing job.

The job may already be complete when returned; callers must not assume
the index exists until [Job.wait](Job.md#wait) resolves.

In LanceDB Enterprise, the returned job tracks this submission only if the
server returns a job ID. If it does not, the job is already complete and
does not wait for the background build; use [Table.waitForIndex](Table.md#waitforindex) and
account for the replacement caveat described in [Table.createIndex](Table.md#createindex).
The same applies when [IndexOptions.existOk](../interfaces/IndexOptions.md#existok) skips the creation: the
returned job is complete and does not wait for an existing build.

#### Parameters

* **column**: `string`

* **options?**: `Partial`&lt;[`IndexOptions`](../interfaces/IndexOptions.md)&gt;

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;`void`&gt;&gt;

***

### currentBranch()

```ts
abstract currentBranch(): null | string
```

The branch of the visible snapshot, or `null` for the main branch.

During Embedded tag time travel, this can differ from the handle's original
branch, which `checkoutLatest()` returns to.

#### Returns

`null` \| `string`

***

### delete()

```ts
abstract delete(predicate): Promise<DeleteResult>
```

Delete the rows that satisfy the predicate.

#### Parameters

* **predicate**: `string`

#### Returns

`Promise`&lt;[`DeleteResult`](../interfaces/DeleteResult.md)&gt;

A promise that resolves to an object
containing the new version number of the table

***

### delta()

```ts
delta(fromVersion, toVersion?): Promise<TableDelta>
```

Compare two persisted versions or same-branch tags on an Embedded table.

`fromVersion` is exclusive and `toVersion` is inclusive. Omitting
`toVersion` uses the version currently visible through this handle,
including a checked-out version. The endpoints are fixed when the delta is
created.

Row readers require stable row IDs at both endpoints. Create the table with
`storageOptions: { new_table_enable_stable_row_ids: "true" }` to enable
them. `listTransactions()` works without stable row IDs.

Row readers reject ranges containing a Restore, or ranges whose transaction
history cannot prove they are restore-free. Recompute the checkpoint with a
full rescan and reinitialize it at the range end version.

LanceDB Enterprise tables reject this operation.

#### Parameters

* **fromVersion**: [`DeltaVersion`](../type-aliases/DeltaVersion.md)

* **toVersion?**: [`DeltaVersion`](../type-aliases/DeltaVersion.md)

#### Returns

`Promise`&lt;[`TableDelta`](TableDelta.md)&gt;

#### Example

```ts
const delta = await table.delta("baseline");
const reader = delta.insertedRows();
console.log((await reader.schema()).fields.map((field) => field.name));
for await (const batch of reader) {
  console.log(batch.getChild("id")?.toJSON());
}
console.log(await delta.listTransactions());
```

***

### disableRTE()

```ts
abstract disableRTE(): Promise<void>
```

Remove the [RTEWriteSpec](../interfaces/RTEWriteSpec.md) from this table, reverting to the standard
`mergeInsert` write path.

Errors if no spec is currently set.

#### Returns

`Promise`&lt;`void`&gt;

***

### display()

```ts
abstract display(): string
```

Return a brief description of the table

#### Returns

`string`

***

### dropColumns()

```ts
abstract dropColumns(columnNames): Promise<DropColumnsResult>
```

Drop one or more columns from the dataset

This is a metadata-only operation and does not remove the data from the
underlying storage. In order to remove the data, you must subsequently
call ``compact_files`` to rewrite the data without the removed columns and
then call ``cleanup_files`` to remove the old files.

Local tables reject dropping source or vector columns referenced by
`embedding_functions` schema metadata, preserving the embedding binding.

#### Parameters

* **columnNames**: `string`[]
    The names of the columns to drop. These can
    be nested column references (e.g. "a.b.c") or top-level column names
    (e.g. "a").

#### Returns

`Promise`&lt;[`DropColumnsResult`](../interfaces/DropColumnsResult.md)&gt;

A promise that resolves to an object
containing the new version number of the table after dropping the columns.

***

### dropIndex()

```ts
abstract dropIndex(name): Promise<void>
```

Drop an index from the table.

#### Parameters

* **name**: `string`
    The name of the index.
    This does not delete the index from disk, it just removes it from the table.
    To delete the index, run [Table#optimize](Table.md#optimize) after dropping the index.
    Use [Table.listIndices](Table.md#listindices) to find the names of the indices.

#### Returns

`Promise`&lt;`void`&gt;

***

### enableRTE()

```ts
abstract enableRTE(spec): Promise<void>
```

Install an [RTEWriteSpec](../interfaces/RTEWriteSpec.md) on this table, selecting Lance's MemWAL
LSM-style write path for future `mergeInsert` calls.

`RTEWriteSpec` chooses one of three sharding strategies via `specType`:

- `"bucket"` — hash-bucket writes by the single-column unenforced primary
  key (`column` and `numBuckets` required).
- `"identity"` — shard by the raw value of a scalar `column`.
- `"unsharded"` — route every write to a single shard.

All variants require the table to have an unenforced primary key
([Table#setUnenforcedPrimaryKey](Table.md#setunenforcedprimarykey)); bucket sharding additionally
requires it to be the single column being bucketed.

Omitting `maintainedIndexes` maintains every index the table has,
including ones created later, and skips a kind the RTE cannot maintain.
Naming them pins an exact set, and a still-building index is rejected
rather than quietly omitted.

#### Parameters

* **spec**: [`RTEWriteSpec`](../interfaces/RTEWriteSpec.md)
    The sharding spec to install.

#### Returns

`Promise`&lt;`void`&gt;

#### Example

```ts
await table.setUnenforcedPrimaryKey("id");
await table.enableRTE({
  specType: "bucket",
  column: "id",
  numBuckets: 16,
  maintainedIndexes: ["id_idx"],
});
```

***

### explainCleanup()

```ts
explainCleanup(_options?): Promise<CleanupPlan>
```

Preview version deletion without creating a job. Execution re-evaluates current state.

#### Parameters

* **\_options?**: [`CleanupOptions`](../interfaces/CleanupOptions.md)

#### Returns

`Promise`&lt;[`CleanupPlan`](../interfaces/CleanupPlan.md)&gt;

***

### explainPrewarmData()

```ts
explainPrewarmData(_options?): Promise<PrewarmDataPlan>
```

Preview prewarm with the same options as [prewarmDataAsync](Table.md#prewarmdataasync), without
submitting a warming job. Requires LanceDB Enterprise with structured SQL
previews, table Select and database/namespace Usage. Reads metadata and
returns the source version, readable plan, and conservative pruning summary.
A later submission plans its own snapshot. Historical and Embedded handles
are unsupported. Unknown measurements remain null.
Custom table implementations can override this method; its default rejects
with an unsupported-operation error.

#### Parameters

* **\_options?**: [`PrewarmDataOptions`](../interfaces/PrewarmDataOptions.md)

#### Returns

`Promise`&lt;[`PrewarmDataPlan`](../interfaces/PrewarmDataPlan.md)&gt;

#### Example

```ts
const plan = await table.explainPrewarmData({
  columns: ["video"], filter: "quality > $minimum", parameters: {minimum: 0.7},
});
console.log(plan.pruning.selectedFragments);
```

***

### fetchBlobFiles()

```ts
abstract fetchBlobFiles(
   column,
   rowIds,
   options?): Promise<(null | BlobFile)[]>
```

Opens lazy blob handles for `column` at the given row IDs using the
table's current checkout.

Preserves input order, duplicates, and nulls. Use this for large payloads.
See [Table.fetchBlobs](Table.md#fetchblobs) for row-ID validity across versions.
One missing or deleted row ID rejects the entire batch, including on remote
tables; no partial handles are returned.

For Enterprise snapshot verification, upgrade every serving node and
ensure gateways forward the version and snapshot identity headers.
During a rolling upgrade, missing or inconsistent echoes can cause an
open or a later read to fail instead of returning data from another snapshot.
Batch row IDs to amortize descriptor lookups on older servers.

#### Parameters

* **column**: `string`

* **rowIds**: readonly (`number` \| `bigint`)[]

* **options?**: [`BlobReadOptions`](../type-aliases/BlobReadOptions.md)

#### Returns

`Promise`&lt;(`null` \| [`BlobFile`](BlobFile.md))[]&gt;

***

### fetchBlobRanges()

```ts
abstract fetchBlobRanges(
   column,
   requests,
   options?): Promise<(null | Buffer)[]>
```

Materializes row-specific byte ranges at the table's current checkout.
Preserves request order, duplicates, and nulls. Zero length returns an empty
buffer for a non-null blob. Invalid ranges or missing rows reject the entire
call. See [Table.fetchBlobs](Table.md#fetchblobs) for row-ID validity across versions.

Remote tables use the batched endpoint when the server advertises support,
splitting at 1024 ranges and 64 MiB, including individual larger ranges.
Older servers use descriptor queries and BlobFile range reads. Both protocols
use one exact branch and version. Errors from an advertised endpoint propagate
without switching protocols. All output bytes occupy memory.

#### Parameters

* **column**: `string`

* **requests**: readonly [`BlobRangeRequest`](../type-aliases/BlobRangeRequest.md)[]

* **options?**: [`BlobReadOptions`](../type-aliases/BlobReadOptions.md)

#### Returns

`Promise`&lt;(`null` \| `Buffer`)[]&gt;

#### Example

```ts
const bytes = await table.fetchBlobRanges("image", [
  { rowId: 10n, offset: 0n, length: 1024n },
]);
```

***

### fetchBlobs()

```ts
abstract fetchBlobs(
   column,
   rowIds,
   options?): Promise<(null | Buffer)[]>
```

Bytes for `column` at row IDs from [Query.withRowId](Query.md#withrowid).

Reads the table's current checkout. IDs from another version can fail after
compaction unless stable row ids are enabled. Results keep input order and
duplicates. Null blobs are `null`. Empty blobs are empty buffers.
One missing or deleted row ID rejects the entire batch, including on remote
tables; no partial results are returned.
Blobs inside lists cannot be fetched by row ID.

Remote servers limit each request to 1024 row IDs and 64 MiB of blob bytes.
The client splits requests automatically and reads an individual larger
blob through the Range route. This method still materializes all bytes in
memory; use [Table.fetchBlobFiles](Table.md#fetchblobfiles) for large values.

#### Parameters

* **column**: `string`

* **rowIds**: readonly (`number` \| `bigint`)[]

* **options?**: [`BlobReadOptions`](../type-aliases/BlobReadOptions.md)

#### Returns

`Promise`&lt;(`null` \| `Buffer`)[]&gt;

***

### flushRTE()

```ts
abstract flushRTE(): Promise<void>
```

Freeze every table shard's active memtable into a new SSTable.

This operation is available on LanceDB Enterprise tables only.

Returns once the freeze is committed. Freezing an empty memtable is a no-op,
so this is safe to call repeatedly.

#### Returns

`Promise`&lt;`void`&gt;

***

### functionColumnStatus()

```ts
abstract functionColumnStatus(column): Promise<FunctionColumnStatus>
```

Return exact freshness status for one Function-backed output column.

#### Parameters

* **column**: `string`

#### Returns

`Promise`&lt;[`FunctionColumnStatus`](../interfaces/FunctionColumnStatus.md)&gt;

***

### functionColumnStatuses()

```ts
abstract functionColumnStatuses(column?): Promise<FunctionColumnStatus[]>
```

Return exact freshness status for Function-backed output columns.

All results describe one server table version. Omit `column` for every
Function output. Rows already failed remain visible and do not prevent
`waitFresh` from completing. A handle pinned to an exact version requests
that version; a latest handle retains normal read-freshness behavior.

#### Parameters

* **column?**: `string`

#### Returns

`Promise`&lt;[`FunctionColumnStatus`](../interfaces/FunctionColumnStatus.md)[]&gt;

***

### functionErrorRows()

```ts
functionErrorRows(options?): Promise<FunctionFailedRow[]>
```

Read current failing inputs, one result per error record.
Requires a complete LanceDB Enterprise workflow version 1 listing with
row identities. Throws if a failed row is no longer addressable in the
table's read snapshot. For materialized views, see the source identities
on each error record returned by [Table#functionErrors](Table.md#functionerrors).

#### Parameters

* **options?**: [`FunctionErrorRowsOptions`](../interfaces/FunctionErrorRowsOptions.md)

#### Returns

`Promise`&lt;[`FunctionFailedRow`](../interfaces/FunctionFailedRow.md)[]&gt;

***

### functionErrors()

```ts
abstract functionErrors(options?): Promise<FunctionErrors>
```

List the per-row errors recorded by Function refreshes on this table.

On LanceDB Enterprise with workflow version 1 or later, the default
lists current failures. Set `history: true` to include retained attempts
for repaired rows. Older deployments keep their existing default listing.
Reading errors requires table read access because messages can include the
input that failed. `errorGroups` describes the returned records.

#### Parameters

* **options?**: [`FunctionErrorsOptions`](../interfaces/FunctionErrorsOptions.md)

#### Returns

`Promise`&lt;[`FunctionErrors`](../interfaces/FunctionErrors.md)&gt;

#### Example

```ts
const errors = await table.functionErrors({ column: "embedding" });
console.log(errors.records, errors.errorGroups);
```

***

### functionProvenance()

```ts
functionProvenance(_column, _options?): Promise<FunctionProvenance>
```

Look up stored Function values in LanceDB Enterprise by stable row ID.
For example, use `table.functionProvenance("embedding", { rowIds: [7n] })`.
Omitting IDs selects all live rows. Requests over 100,000 rows fail.

#### Parameters

* **\_column**: `string`

* **\_options?**: [`FunctionProvenanceOptions`](../interfaces/FunctionProvenanceOptions.md)

#### Returns

`Promise`&lt;[`FunctionProvenance`](../interfaces/FunctionProvenance.md)&gt;

***

### getRTESpec()

```ts
abstract getRTESpec(): Promise<undefined | RTEWriteSpec>
```

Read the [RTEWriteSpec](../interfaces/RTEWriteSpec.md) currently installed on this table.

Resolves to `undefined` when the RTE write path is not enabled (no
spec has been set, or it was removed with [Table#disableRTE](Table.md#disablerte)).
The spec is the one installed, including its maintained-index selection:
an absent `maintainedIndexes` for every index the table has, an empty
array for none.

#### Returns

`Promise`&lt;`undefined` \| [`RTEWriteSpec`](../interfaces/RTEWriteSpec.md)&gt;

***

### getRTEStats()

```ts
abstract getRTEStats(includeSstableRows?): Promise<undefined | RTEStats>
```

Read live per-table-shard RTE state.

This operation is available on LanceDB Enterprise tables only.

Answers "how far behind is my fresh tier", "which table shard is hot", and
"why is my fresh-tier vector search brute-force". Mutates no table state.

Resolves to `undefined` only when the RTE write path is not enabled.

#### Parameters

* **includeSstableRows?**: `boolean`
    Also count rows per SSTable.
    Off by default because each count opens an uncached Lance dataset.

#### Returns

`Promise`&lt;`undefined` \| [`RTEStats`](../interfaces/RTEStats.md)&gt;

***

### getTableOverrides()

```ts
getTableOverrides(): Promise<Record<string, unknown>>
```

Read the stored overrides for a remote Enterprise table.

Overrides configure background behavior such as automatic compaction,
cleanup, and reindex execution. Keys use the server's snake_case names.
Returns an empty object when no overrides are set. Local tables are unsupported.
Custom table implementations inherit a default rejection unless they override
this method.

#### Returns

`Promise`&lt;`Record`&lt;`string`, `unknown`&gt;&gt;

***

### indexStats()

```ts
abstract indexStats(name): Promise<undefined | IndexStatistics>
```

List all the stats of a specified index

#### Parameters

* **name**: `string`
    The name of the index.

#### Returns

`Promise`&lt;`undefined` \| [`IndexStatistics`](../interfaces/IndexStatistics.md)&gt;

The stats of the index. If the index does not exist, it will return undefined

Use [Table.listIndices](Table.md#listindices) to find the names of the indices.

***

### initialStorageOptions()

```ts
abstract initialStorageOptions(): Promise<undefined | null | Record<string, string>>
```

Get the initial storage options that were passed in when opening this table.

For dynamically refreshed options (e.g., credential vending), use
[Table.latestStorageOptions](Table.md#lateststorageoptions).

Warning: This is an internal API and the return value is subject to change.

#### Returns

`Promise`&lt;`undefined` \| `null` \| `Record`&lt;`string`, `string`&gt;&gt;

The storage options, or undefined if no storage options were configured.

***

### isOpen()

```ts
abstract isOpen(): boolean
```

Return true if the table has not been closed

#### Returns

`boolean`

***

### latestStorageOptions()

```ts
abstract latestStorageOptions(): Promise<undefined | null | Record<string, string>>
```

Get the latest storage options, refreshing from provider if configured.

This method is useful for credential vending scenarios where storage options
may be refreshed dynamically. If no dynamic provider is configured, this
returns the initial static options.

Warning: This is an internal API and the return value is subject to change.

#### Returns

`Promise`&lt;`undefined` \| `null` \| `Record`&lt;`string`, `string`&gt;&gt;

The storage options, or undefined if no storage options were configured.

***

### listBases()

```ts
listBases(): Promise<BasePath[]>
```

List registered bases with their IDs in the current Embedded checkout.
Ordering is unspecified.

#### Returns

`Promise`&lt;[`BasePath`](../interfaces/BasePath.md)[]&gt;

#### Example

```typescript
for (const base of await table.listBases()) {
  console.log(base.id, base.path);
}
```

***

### listIndices()

```ts
abstract listIndices(): Promise<IndexConfig[]>
```

List all indices that have been created with [Table.createIndex](Table.md#createindex)

On older Enterprise servers, this method omits indices named `.`, `..` or
the empty string because their statistics cannot be requested safely.

On LanceDB Enterprise tables, an index whose build hasn't finished may be
missing (vector indices) or listed with 0 indexed rows (scalar and FTS
indices), and `numUnindexedRows` may be undefined. Use
[Table.waitForIndex](Table.md#waitforindex) to wait until an index is ready.

#### Returns

`Promise`&lt;[`IndexConfig`](../interfaces/IndexConfig.md)[]&gt;

***

### listVersions()

```ts
abstract listVersions(): Promise<Version[]>
```

List all the versions of the table

#### Returns

`Promise`&lt;[`Version`](../interfaces/Version.md)[]&gt;

***

### mergeInsert()

```ts
abstract mergeInsert(on): MergeInsertBuilder
```

Create a [MergeInsertBuilder](MergeInsertBuilder.md), which combines new data with the
existing table in a single transaction — inserting, updating and deleting
rows depending on how they match.

#### Parameters

* **on**: `string` \| `string`[]
    The column, or columns, to match source rows against target
    rows on. Typically a key or id column. Several columns match on the
    composite key: a source row updates a target row only when it agrees on
    every one of them.

#### Returns

[`MergeInsertBuilder`](MergeInsertBuilder.md)

***

### openBlobFile()

```ts
openBlobFile(_descriptor, _options?): Promise<null | BlobFile>
```

Opens a lazy handle from a source-bearing SQL `blob_descriptor` result.

The descriptor's source pins the table version, branch, column and row
identity, so opening does not change this table's checkout. Null
descriptors return `null`. Payload bytes load only when the returned
handle is read. Pass BlobReadOptions.signal to cancel the open.

#### Parameters

* **\_descriptor**: `null` \| [`BlobDescriptor`](../interfaces/BlobDescriptor.md)

* **\_options?**: [`BlobReadOptions`](../type-aliases/BlobReadOptions.md)

#### Returns

`Promise`&lt;`null` \| [`BlobFile`](BlobFile.md)&gt;

#### Example

```ts
const rows = await table
  .query()
  .select({ video: "blob_descriptor(video)" })
  .toArray();
const handle = await table.openBlobFile(rows[0].video);
if (handle) {
  const header = await handle.readRange(0n, 16n);
  await handle.close();
}
```

***

### openBlobFiles()

```ts
openBlobFiles(descriptors, options?): AsyncGenerator<null | BlobFile, any, unknown>
```

Opens source-bearing descriptors in iteration order, preserving nulls.
Handles open lazily as the iterable advances. Close each non-null handle
after use.

#### Parameters

* **descriptors**: `Iterable`&lt;`null` \| [`BlobDescriptor`](../interfaces/BlobDescriptor.md)&gt;

* **options?**: [`BlobReadOptions`](../type-aliases/BlobReadOptions.md)

#### Returns

`AsyncGenerator`&lt;`null` \| [`BlobFile`](BlobFile.md), `any`, `unknown`&gt;

***

### openWrite()

```ts
openWrite(_writeId): Promise<StagedWrite>
```

Reopen a staged write on its original writable table and branch.

#### Parameters

* **\_writeId**: `string`

#### Returns

`Promise`&lt;[`StagedWrite`](StagedWrite.md)&gt;

***

### optimize()

```ts
abstract optimize(options?): Promise<OptimizeStats>
```

Optimize the on-disk data and indices for better performance.

Modeled after ``VACUUM`` in PostgreSQL.

 Optimization covers three operations:

 - Compaction: Merges small files into larger ones
 - Prune: Removes old versions of the dataset
 - Index: Optimizes the indices, adding new data to existing indices

 The frequency an application should call optimize is based on the frequency of
 data modifications.  If data is frequently added, deleted, or updated then
 optimize should be run frequently.  A good rule of thumb is to run optimize if
 you have added or modified 100,000 or more records or run more than 20 data
 modification operations.

TypeScript callers cannot enable deferred index remapping. On tables
with stable row IDs, deferring remapping in Lance requires every index
to store row addresses and support fragment reuse. Vector indexes store
stable row IDs by default, and older indexes may also be incompatible.

LanceDB Enterprise supports only compaction. Supplying `indexOptions`,
`cleanupOlderThan` or `deleteUnverified: true` rejects the call before
submission. Otherwise the call resolves with zeroed pruning statistics
when the compaction job is submitted.
`compactionOptions` can tune the four per-job settings documented in
[CompactionOptions](../interfaces/CompactionOptions.md). Older-server errors are propagated without
retrying with the settings removed.

#### Parameters

* **options?**: `Partial`&lt;[`OptimizeOptions`](../interfaces/OptimizeOptions.md)&gt;

#### Returns

`Promise`&lt;[`OptimizeStats`](../interfaces/OptimizeStats.md)&gt;

***

### optimizeIndices()

```ts
optimizeIndices(_options?): Promise<void>
```

Run index maintenance on a LanceDB Embedded table.

The returned promise rejects if the backend does not support explicit index maintenance.

#### Parameters

* **\_options?**: [`OptimizeIndicesOptions`](../interfaces/OptimizeIndicesOptions.md)

#### Returns

`Promise`&lt;`void`&gt;

#### Example

```ts
await table.optimizeIndices({ indexNames: ["id_idx"] });
```

***

### prewarmData()

#### prewarmData(options)

```ts
abstract prewarmData(options?): Promise<void>
```

Prewarm one or more columns of data in the table.

This will load the column data into the page cache so that future queries that
read those columns avoid the initial cold-start latency.  This call initiates
prewarming and returns once the request is accepted; the warming itself may
continue in the background. Submission uses SQL PREWARM and needs Flight
SQL connectivity. Use [prewarmDataAsync](Table.md#prewarmdataasync) to retain the job handle.

Prewarming is generally useful for columns used in filters or projections.
Large columns (e.g. high-dimensional vectors or binary data) may not be
practical to prewarm.

This feature is currently only supported in LanceDB Enterprise.

##### Parameters

* **options?**: [`PrewarmDataOptions`](../interfaces/PrewarmDataOptions.md)
    Columns, a metadata-pruning filter, and per-executor concurrency.
    Omitted or empty columns warm every column.

##### Returns

`Promise`&lt;`void`&gt;

##### Example

```ts
await table.prewarmData({
  columns: ["payload"], filter: "quality > 0.7", concurrency: 4,
});
```

#### prewarmData(columns)

```ts
abstract prewarmData(columns?): Promise<void>
```

Submit data prewarm using the columns-array form and return after acceptance.

##### Parameters

* **columns?**: `string`[]
    Columns to warm; omitted or empty means every column.

##### Returns

`Promise`&lt;`void`&gt;

***

### prewarmDataAsync()

```ts
abstract prewarmDataAsync(options?): Promise<Job<PrewarmDataResult>>
```

Submit data prewarm through SQL and return its durable warming-job handle.

The table handle supplies the branch and namespace. Requires a compatible
SQL PREWARM server and Flight SQL connectivity. Standard authorization
requires table Select and database/namespace Usage. Status/wait use generic
HTTP job APIs; events and cancellation retain their own privileges.
No REST fallback or option-dropping retry is performed. Historical-version
handles are unsupported; call `checkoutLatest()` first.

Submission returns after acceptance. Use `job.wait()` for completion, or
save `job.id` and reopen it with `db.openJob(id)`. A timeout does not cancel
the job. After `job.refresh()`, `job.spec.table_version` is the pinned version.

#### Parameters

* **options?**: [`PrewarmDataOptions`](../interfaces/PrewarmDataOptions.md)

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;[`PrewarmDataResult`](../interfaces/PrewarmDataResult.md)&gt;&gt;

#### Example

```ts
const job = await table.prewarmDataAsync({
  columns: ["video"], filter: "quality > $minimum",
  parameters: { minimum: 0.7 }, concurrency: 4,
});
await job.wait();
```

***

### prewarmIndex()

```ts
abstract prewarmIndex(name): Promise<void>
```

Prewarm an index in the table.

#### Parameters

* **name**: `string`
    The name of the index.
    This will load the index into memory.  This may reduce the cold-start time for
    future queries.  If the index does not fit in the cache then this call may be
    wasteful.

#### Returns

`Promise`&lt;`void`&gt;

***

### quarantineFailed()

```ts
quarantineFailed(_column, _options?): Promise<number>
```

Quarantine current failures and return the number of affected rows.
Set `quarantined: false` to release them for future refreshes.
Requires LanceDB Enterprise Function failure workflow version 1 or later.

#### Parameters

* **\_column**: `string`

* **\_options?**: [`FunctionQuarantineOptions`](../interfaces/FunctionQuarantineOptions.md)

#### Returns

`Promise`&lt;`number`&gt;

***

### query()

```ts
abstract query(): Query
```

Create a [Query](Query.md) Builder.

Queries allow you to search your existing data.  By default the query will
return all the data in the table.  The builder
returned by this method can be used to control the query using filtering,
vector similarity, sorting, and more. Use [Query#scanInOrder](Query.md#scaninorder) to
require manifest order.

Note: By default, all columns are returned.  For best performance, you should
only fetch the columns you need.

When appropriate, various indices and statistics based pruning will be used to
accelerate the query.

#### Returns

[`Query`](Query.md)

A builder that can be used to parameterize the query

#### Examples

```ts
// SQL-style filtering
//
// This query will return up to 1000 rows whose value in the `id` column
// is greater than 5. LanceDb supports a broad set of filtering functions.
for await (const batch of table
  .query()
  .where("id > 1")
  .select(["id"])
  .limit(20)) {
  console.log(batch);
}
```

```ts
// Vector Similarity Search
//
// This example will find the 10 rows whose value in the "vector" column are
// closest to the query vector [1.0, 2.0, 3.0].  If an index has been created
// on the "vector" column then this will perform an ANN search.
//
// The `refineFactor` and `nprobes` methods are used to control the recall /
// latency tradeoff of the search.
for await (const batch of table
  .query()
  .where("id > 1")
  .select(["id"])
  .limit(20)) {
  console.log(batch);
}
```

```ts
// Scan the full dataset
//
// This query will return everything in the table.
for await (const batch of table.query()) {
  console.log(batch);
}
```

***

### refreshColumn()

```ts
abstract refreshColumn(column, options?): Promise<RefreshColumnResult>
```

Fill the rows of a computed column that hold no value yet.
Local refresh requires a source build with `experimental-functions`.

Rows appended since the last refresh are filled by the next one, and
rows whose inputs changed since they were computed are recomputed;
everything else is left as it is. LanceDB Embedded only: in LanceDB
Enterprise a refresh runs as a server job, through [Table#refreshColumnAsync](Table.md#refreshcolumnasync).

#### Parameters

* **column**: `string`
    The name of the computed column to fill.

* **options?**: [`RefreshColumnOptions`](../interfaces/RefreshColumnOptions.md)
    Refresh options, all LanceDB
    Enterprise only; see [Table#refreshColumnAsync](Table.md#refreshcolumnasync).

#### Returns

`Promise`&lt;[`RefreshColumnResult`](../interfaces/RefreshColumnResult.md)&gt;

A promise that resolves to the
number of rows filled and the new version number of the table.

***

### refreshColumnAsync()

```ts
abstract refreshColumnAsync(column, options?): Promise<Job<void>>
```

Like [Table#refreshColumn](Table.md#refreshcolumn), but returns a handle to the refresh
job instead of blocking until it completes.
LanceDB Embedded refresh requires a source build with
`experimental-functions`. LanceDB Enterprise jobs do not require this
feature.

The job may already be complete when returned; callers must not assume
the column is filled until [Job.wait](Job.md#wait) resolves. Invalid input --
an unknown column, or one that is not computed -- rejects here rather
than failing the job. In LanceDB Embedded the job runs in-process; in
LanceDB Enterprise it is the server's backfill job.

#### Parameters

* **column**: `string`
    The name of the computed column to fill.

* **options?**: [`RefreshColumnOptions`](../interfaces/RefreshColumnOptions.md)
    Refresh options, mirroring the SQL
    `REFRESH COLUMN ... WHERE ... WITH (...)` form: `where` narrows the rows,
    `errorPolicy`, `maxFailedFraction`, `maxFailedRows`, `rowTimeoutSeconds`
    and `initTimeoutSeconds` govern failing rows. `batchSize`, `gpuClass`,
    `maxConcurrency`, `totalCpuMillis`, `totalMemoryBytes`, `supervisorResources`,
    `planningWorkers` and `maxExecutorProcessesPerWorker` size registered
    Function refreshes. `retryPolicy` overrides user-code retries only when
    repeating partial work is safe; set `maxAttempts: 1` to disable retries.
    `errorClassification` replaces the version's retry eligibility rules for
    this refresh. Use it with platform-managed retries. It is mutually
    exclusive with `retryPolicy`.
    `maxConcurrency` overrides the registered default for this logical
    execution only and is a positive integer; it is not an account-wide
    quota. `totalCpuMillis`, `totalMemoryBytes`, and `totalGpuCount` override
    their corresponding execution-wide resource limits independently. Unset
    values inherit column defaults, then Function defaults, then deployment
    defaults. A zero GPU limit is valid for CPU-only Functions.
    `supervisorResources` and `planningWorkers.resources` are per-pod sizes.
    `numWorkers` applies only to expression columns.
    `publicationIntervalRows` opts into publishing completed Function split
    ranges once their accumulated unpublished rows reach the threshold.
    It must be a positive safe integer and requires non-Blob Function outputs.
    Omit it for whole-fragment publication. Publications can exceed the
    threshold, and remaining rows publish at completion.

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;`void`&gt;&gt;

#### Example

```ts
const job = await table.refreshColumnAsync("embedding", {
  where: "published_at > '2026-01-01'",
  totalCpuMillis: 8000,
  totalMemoryBytes: 16 * 1024 ** 3,
  maxConcurrency: 4,
  publicationIntervalRows: 10000,
  errorPolicy: "skip",
  maxFailedFraction: 0.01,
  rowTimeoutSeconds: 30,
});
await job.wait();
console.log(await job.status()); // "finished"
```

***

### resetTableOverrides()

```ts
resetTableOverrides(): Promise<Record<string, unknown>>
```

Clear a remote Enterprise table's overrides and return an empty object.
Local tables and custom table implementations without override support reject
this operation.

#### Returns

`Promise`&lt;`Record`&lt;`string`, `unknown`&gt;&gt;

***

### restore()

```ts
abstract restore(): Promise<void>
```

Restore the table to the currently checked out version

LanceDB Embedded rejects a snapshot on another branch before writing.
Open that branch with [Branches.checkout](Branches.md#checkout) before restoring its tag.

This operation will fail if checkout has not been called previously

This operation will overwrite the latest version of the table with a
previous version.  Any changes made since the checked out version will
no longer be visible.

Once the operation concludes the table will no longer be in a checked
out state and the read_consistency_interval, if any, will apply.

#### Returns

`Promise`&lt;`void`&gt;

***

### resumeRefresh()

```ts
resumeRefresh(_jobId): Promise<Job<RefreshColumnJobResult>>
```

Resume a failed Function refresh on this table's current branch.
Requires a LanceDB Enterprise server that supports job recovery.
The server can reject the request if replay would be unsafe.

#### Parameters

* **\_jobId**: `string`

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;[`RefreshColumnJobResult`](../interfaces/RefreshColumnJobResult.md)&gt;&gt;

The successor job. Call its `wait()` method for the refresh result.

#### Example

```ts
const job = await table.resumeRefresh(failedJobId);
const result = await job.wait();
```

***

### retryFailed()

```ts
retryFailed(_column, _options?): Promise<Job<RefreshColumnJobResult>>
```

Start a job to retry exactly the current failures of one Function column.
Filters apply on the server. Quarantined rows are excluded by default.
Requires LanceDB Enterprise Function failure workflow version 1 or later.

#### Parameters

* **\_column**: `string`

* **\_options?**: [`RetryFailedOptions`](../interfaces/RetryFailedOptions.md)

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;[`RefreshColumnJobResult`](../interfaces/RefreshColumnJobResult.md)&gt;&gt;

***

### schema()

```ts
abstract schema(): Promise<Schema<any>>
```

Get the schema of the table.

#### Returns

`Promise`&lt;`Schema`&lt;`any`&gt;&gt;

***

### search()

```ts
abstract search(
   query,
   queryType?,
   ftsColumns?): VectorQuery | Query | AutoQuery
```

Create a search query to find the nearest neighbors
of the given query

#### Parameters

* **query**: `string` \| [`IntoVector`](../type-aliases/IntoVector.md) \| [`MultiVector`](../type-aliases/MultiVector.md) \| [`FullTextQuery`](../interfaces/FullTextQuery.md)
    the query, a vector or string

* **queryType?**: `string`
    the type of the query, "vector", "fts", "hybrid", or "auto"

* **ftsColumns?**: `string` \| `string`[]
    the columns to search in for full text search
    for now, only one column can be searched at a time.
    When `query` is a [FullTextQuery](../interfaces/FullTextQuery.md), these must match the query's own
    column(s), in the same order for a [MultiMatchQuery](MultiMatchQuery.md), or a
    "Conflicting columns" error is thrown. Omit them to search the query's
    own columns.
    when "auto" is used, if the query is a string and an embedding function is defined, it will be treated as a vector query
    if the query is a string and no embedding function is defined, it will be treated as a full text search query
    when "hybrid" is used, `query` must be a string; an embedding function is used to embed `query` for vector search alongside full text search on `ftsColumns`

#### Returns

[`VectorQuery`](VectorQuery.md) \| [`Query`](Query.md) \| [`AutoQuery`](AutoQuery.md)

***

### setUnenforcedPrimaryKey()

```ts
abstract setUnenforcedPrimaryKey(columns): Promise<void>
```

Set the unenforced primary key for this table to a single column.

"Unenforced" means LanceDB does not check uniqueness on writes; the
column is recorded in the schema as the primary key for use by features
such as `merge_insert`. Only single-column primary keys are supported,
and the key cannot be changed once set.

#### Parameters

* **columns**: `string` \| `string`[]
    The primary key column. A one-element
    array is also accepted; passing more than one column is rejected.

#### Returns

`Promise`&lt;`void`&gt;

***

### snippetGenerator()

```ts
snippetGenerator(
   indexName,
   query,
   options?): Promise<SnippetGenerator>
```

Create a reusable [SnippetGenerator](SnippetGenerator.md) from an FTS index snapshot.

Supported on both LanceDB Embedded and LanceDB Enterprise tables. The
returned generator snapshots the index configuration when created and runs
on the client. Recreate it after changing the index.

Supports simple, whitespace, raw and ICU text tokenizers.
Matches exact normalized terms by default (`phrase: false`) or an ordered
phrase preserving token position gaps (`phrase: true`), within a source
budget of `maxChars` Unicode scalar values (default `200`) measured before
HTML escaping and `<mark>` tags are added.

Rows found by a prefix or fuzzy match, or by a phrase query with `slop`,
can have no excerpt. Older unpartitioned indexes can also split words
differently around combining marks. When `snippet` returns `null`, show the
original text and escape it first.

#### Parameters

* **indexName**: `string`
    Name of the FTS index whose tokenizer settings to snapshot.

* **query**: `string`
    Plain text with up to 128 analyzed terms. Query syntax is not interpreted.

* **options?**: [`SnippetGeneratorOptions`](../interfaces/SnippetGeneratorOptions.md)
    Optional phrase-matching and character-budget settings.

#### Returns

`Promise`&lt;[`SnippetGenerator`](SnippetGenerator.md)&gt;

A reusable [SnippetGenerator](SnippetGenerator.md).

#### Example

```ts
const generator = await table.snippetGenerator("doc_idx", "running cafes", {
  maxChars: 120,
});
const excerpt = await generator.snippet("Running in cafés is fun.");
```

***

### stats()

```ts
abstract stats(): Promise<TableStatistics>
```

Returns table and fragment statistics.

In LanceDB Enterprise, statistics for a checked-out version require
server support for versioned table statistics. Older servers return
statistics for the latest version of the selected branch.

#### Returns

`Promise`&lt;[`TableStatistics`](../interfaces/TableStatistics.md)&gt;

The table and fragment statistics

***

### tags()

```ts
abstract tags(): Promise<Tags>
```

Get a tags manager for this table.

Tags allow you to label specific versions of a table with a human-readable name.
The returned tags manager can be used to list, create, update, or delete tags.

#### Returns

`Promise`&lt;[`Tags`](Tags.md)&gt;

A tags manager for this table

#### Example

```typescript
const tagsManager = await table.tags();
await tagsManager.create("v1", 1);
const tags = await tagsManager.list();
console.log(tags); // { "v1": { version: 1, manifestSize: ... } }
```

***

### takeBlobFiles()

```ts
takeBlobFiles(
   _column,
   _offsets,
   _options?): Promise<(null | BlobFile)[]>
```

Opens lazy blob handles for `column` by zero-based row position among the
rows visible in the table's current checkout.

Handles follow the order of `offsets`, and a repeated offset gets its own
handle with its own cursor. A null blob returns `null`. An empty blob
returns a handle whose `size()` is `0n`. One invalid or out-of-range offset
rejects the whole call. An empty array returns `[]`.

Offsets count live rows, so their meaning can change after deletions or
compaction. Returned handles stay bound to the version selected when they
were opened, which must remain available until reads finish.

LanceDB Embedded supports Blob v1 and v2. LanceDB Enterprise requires
Blob v2 on a native table and a gateway that verifies query snapshots.
Realtime/MemWAL tables are not supported. When Enterprise direct Blob reads
are enabled, eligible ranges at or above the client's threshold can use
them. The client threshold defaults to 32 MiB.

#### Parameters

* **\_column**: `string`

* **\_offsets**: readonly `number`[]

* **\_options?**: [`BlobReadOptions`](../type-aliases/BlobReadOptions.md)

#### Returns

`Promise`&lt;(`null` \| [`BlobFile`](BlobFile.md))[]&gt;

#### Throws

If an offset is not a non-negative safe integer, or is out of range.

#### Example

```ts
for (const video of await table.takeBlobFiles("video", [5, 1, 5])) {
  if (video) {
    const header = await video.read(4096n);
    await video.close();
  }
}
```

***

### takeOffsets()

```ts
abstract takeOffsets(offsets, options?): TakeQuery
```

Create a query that returns a subset of the rows in the table.

By default, result order is unspecified. Set `preserveOrder: true` to
return found rows in input order, including repeated offsets. Missing
offsets are omitted. Ordered takes buffer the distinct matching rows
before returning results.

#### Parameters

* **offsets**: `number`[]
    The offsets of the rows to return.

* **options?**
    Set `preserveOrder` to return rows in input order.

* **options.preserveOrder?**: `boolean`

#### Returns

[`TakeQuery`](TakeQuery.md)

A builder that can be used to parameterize the query.

#### Throws

If an offset is not a non-negative safe integer.

***

### takeRowIds()

```ts
abstract takeRowIds(rowIds): TakeQuery
```

Create a query that returns a subset of the rows in the table.

#### Parameters

* **rowIds**: readonly (`number` \| `bigint`)[]
    The row ids of the rows to return.
    Row ids returned by `withRowId()` are `bigint`, so `bigint[]` is supported.
    For convenience / backwards compatibility, `number[]` is also accepted (for
    small row ids that fit in a safe integer).

#### Returns

[`TakeQuery`](TakeQuery.md)

A builder that can be used to parameterize the query.

***

### toArrow()

```ts
abstract toArrow(): Promise<Table<any>>
```

Return the table as an arrow table

#### Returns

`Promise`&lt;`Table`&lt;`any`&gt;&gt;

***

### tokenize()

```ts
abstract tokenize(query, options): Promise<FtsToken[]>
```

Tokenize a full-text search query using the tokenizer configured on an FTS index.

Specify exactly one of `column` or `indexName`.

Tokenization runs on the client. Supported Jieba and Lindera dictionaries
are downloaded on first use and reused offline. For an Enterprise index,
the client dictionary must match the server's dictionary. To use a
preinstalled dictionary, set `LANCE_LANGUAGE_MODEL_HOME`.

#### Parameters

* **query**: `string`

* **options**: [`TokenizeTableOptions`](../type-aliases/TokenizeTableOptions.md)

#### Returns

`Promise`&lt;[`FtsToken`](../interfaces/FtsToken.md)[]&gt;

***

### update()

#### update(opts)

```ts
abstract update(opts): Promise<UpdateResult>
```

Update existing records in the table.

Direct column values also accept 64-bit `bigint`, `Float32Array` with
finite elements, and the Arrow vectors that queries return for vector
and list columns. A vector of dates, times, timestamps, decimals, structs or
maps is rejected.

##### Parameters

* **opts**: `object` & `Partial`&lt;[`UpdateOptions`](../interfaces/UpdateOptions.md)&gt;

##### Returns

`Promise`&lt;[`UpdateResult`](../interfaces/UpdateResult.md)&gt;

A promise that resolves to an object containing
the number of rows updated and the new version number

##### Example

```ts
table.update({where:"x = 2", values:{"vector": [10, 10]}})
```

#### update(opts)

```ts
abstract update(opts): Promise<UpdateResult>
```

Update existing records in the Table

##### Parameters

* **opts**: `object` & `Partial`&lt;[`UpdateOptions`](../interfaces/UpdateOptions.md)&gt;

##### Returns

`Promise`&lt;[`UpdateResult`](../interfaces/UpdateResult.md)&gt;

A promise that resolves to an object containing
the number of rows updated and the new version number

##### Example

```ts
table.update({where:"x = 2", valuesSql:{"x": "x + 1"}})
```

#### update(updates, options)

```ts
abstract update(updates, options?): Promise<UpdateResult>
```

Update existing records in the Table

An update operation can be used to adjust existing values.  Use the
returned builder to specify which columns to update.  The new value
can be a literal value (e.g. replacing nulls with some default value)
or an expression applied to the old value (e.g. incrementing a value)

An optional condition can be specified (e.g. "only update if the old
value is 0")

Note: if your condition is something like "some_id_column == 7" and
you are updating many rows (with different ids) then you will get
better performance with a single [`merge_insert`] call instead of
repeatedly calling this method.

##### Parameters

* **updates**: `Map`&lt;`string`, `string`&gt; \| `Record`&lt;`string`, `string`&gt;
    the
    columns to update

* **options?**: `Partial`&lt;[`UpdateOptions`](../interfaces/UpdateOptions.md)&gt;
    additional options to control
    the update behavior

##### Returns

`Promise`&lt;[`UpdateResult`](../interfaces/UpdateResult.md)&gt;

A promise that resolves to an object
containing the number of rows updated and the new version number

Keys in the map should specify the name of the column to update.
Values in the map provide the new value of the column.  These can
be SQL literal strings (e.g. "7" or "'foo'") or they can be expressions
based on the row being updated (e.g. "my_col + 1")

***

### updateFieldMetadata()

```ts
abstract updateFieldMetadata(updates): Promise<UpdateFieldMetadataResult>
```

Update per-field (column) metadata.

The following keys are treated specially, by convention, and should be
used when appropriate:

- `lancedb:description`: for a human-readable description of a field.
- `lancedb:tag:<name>`: for a user-defined key-value tag, where the suffix
  names the tag category; e.g. `lancedb:tag:model: "clip"`.
- `lancedb:status`: for status options (`production`, `candidate`,
  `deprecated`, `archived`) to designate the current life cycle state of
  this column.

#### Parameters

* **updates**: [`FieldMetadataUpdate`](../interfaces/FieldMetadataUpdate.md)[]
    One or more per-field updates. Each
    update's metadata is merged into the field's existing metadata by default;
    a value of `null` deletes that key, and `replace: true` swaps the whole map.

#### Returns

`Promise`&lt;[`UpdateFieldMetadataResult`](../interfaces/UpdateFieldMetadataResult.md)&gt;

resolves to the new table version.

***

### updateTableOverrides()

```ts
updateTableOverrides(overrides): Promise<Record<string, unknown>>
```

Recursively merge overrides into a remote Enterprise table's stored overrides.

Fetches the current overrides, merges nested objects locally, then sends the
complete replacement using REST PUT. Other values replace existing values;
unrelated fields from the read snapshot are preserved. This read-modify-write
is not atomic: concurrent edits can be overwritten, even to unrelated fields.
Coordinate writers when concurrent edits must be preserved. An empty update
only reads and returns the current overrides.

Unlike this SDK method, CLI `set` and REST PUT replace the overrides object
without merging. Use [Table.resetTableOverrides](Table.md#resettableoverrides) to clear all overrides.
Local tables and custom table implementations without override support reject
this operation.

#### Parameters

* **overrides**: `Record`&lt;`string`, `unknown`&gt;

#### Returns

`Promise`&lt;`Record`&lt;`string`, `unknown`&gt;&gt;

#### Example

```ts
await table.updateTableOverrides({
  job_types: { compaction: { enabled: false } },
});
```

***

### upgradeColumn()

```ts
upgradeColumn(_column, _options): Promise<Job<RefreshColumnJobResult>>
```

Start an upgrade to an existing immutable Function version and choose
which rows to recompute. New and changed inputs use the new version.
Requires LanceDB Enterprise Function failure workflow version 1 or later.

#### Parameters

* **\_column**: `string`

* **\_options**: [`UpgradeColumnOptions`](../interfaces/UpgradeColumnOptions.md)

#### Returns

`Promise`&lt;[`Job`](Job.md)&lt;[`RefreshColumnJobResult`](../interfaces/RefreshColumnJobResult.md)&gt;&gt;

***

### vectorSearch()

```ts
abstract vectorSearch(vector): VectorQuery
```

Search the table with a given query vector.

This is a convenience method for preparing a vector query. For a single
vector, it is the same thing as calling `nearestTo` on the builder
returned by `query`.

The vector can come from a row that a query returned, such as
`row.vector`. A multivector row and an array of row vectors work too.
A multivector row that mixes vectors and nulls is refused.

#### Parameters

* **vector**: [`IntoVector`](../type-aliases/IntoVector.md) \| [`MultiVector`](../type-aliases/MultiVector.md)

#### Returns

[`VectorQuery`](VectorQuery.md)

#### See

[Query#nearestTo](Query.md#nearestto) for more details.

***

### version()

```ts
abstract version(): Promise<number>
```

Retrieve the version of the table

#### Returns

`Promise`&lt;`number`&gt;

***

### versionTransaction()

```ts
versionTransaction(version): Promise<VersionTransaction>
```

Read the transaction that produced one version on the current branch.

Only that version is read. Unlike [Table.delta](Table.md#delta), no earlier version
has to exist, so this works for version 1 and after cleanup has removed
the versions before `version`. The lookup does not depend on, or change,
the checked-out version.

LanceDB Enterprise tables reject this operation.

#### Parameters

* **version**: `number` \| `bigint`
    The version to read, starting at 1. A
    `bigint` is also accepted, to interoperate with [TableDelta](TableDelta.md) and
    [TableDeltaTransaction.readVersion](../interfaces/TableDeltaTransaction.md#readversion). The result reports `version` as
    a `number`, like [Table.version](Table.md#version), so it is not exact above
    `Number.MAX_SAFE_INTEGER`.

#### Returns

`Promise`&lt;[`VersionTransaction`](../interfaces/VersionTransaction.md)&gt;

#### Throws

If `version` is not a valid integer input (a fraction, a negative
value, an unsafe `number`, or a `bigint` too large for a u64), if it is 0 or
does not exist on the current branch (including versions removed by
cleanup), or if this is a LanceDB Enterprise table.

#### Example

```ts
const record = await table.versionTransaction(await table.version());
console.log(record.timestamp, record.transaction?.operation);
```

***

### waitForIndex()

```ts
abstract waitForIndex(indexNames, timeoutSeconds): Promise<void>
```

Waits for asynchronous indexing to complete on the table.

#### Parameters

* **indexNames**: `string`[]
    The name of the indices to wait for

* **timeoutSeconds**: `number`
    The number of seconds to wait before timing out
    This will raise an error if the indices are not created and fully indexed within the timeout.

#### Returns

`Promise`&lt;`void`&gt;

***

### waitFresh()

```ts
abstract waitFresh(column, timeoutSeconds?): Promise<FunctionColumnStatus>
```

Poll until no stale or never-computed rows remain.

Only HTTP 503 with the exact finalization-pending error code is retried;
every other error propagates. Failed rows do not block completion.

#### Parameters

* **column**: `string`

* **timeoutSeconds?**: `number`

#### Returns

`Promise`&lt;[`FunctionColumnStatus`](../interfaces/FunctionColumnStatus.md)&gt;

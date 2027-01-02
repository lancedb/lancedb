[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / VectorQuery

# Class: VectorQuery

A builder used to construct a vector search

This builder can be reused to execute the query many times.

When this query also carries a full-text search (a hybrid query) on
a namespace connection with QueryTable pushdown, both legs read
one pinned snapshot: the version the table handle currently
resolves to (its cached branch version, after any read-consistency
refresh), or the checked-out version on a pinned handle. Both
namespace requests carry that version, so a commit landing between
the two leg reads cannot mix generations in one result, and
commits after the pin do not affect the query. To read a fresher
snapshot, refresh the handle before querying: `checkoutLatest()`
moves it to the branch's latest version, `checkout(version)` pins
an explicit version, and reopening the table resolves the latest
version again.

## See

[Query#nearestTo](Query.md#nearestto)

## Extends

- `StandardQueryBase`&lt;`NativeVectorQuery`&gt;

## Properties

### inner

```ts
protected inner: VectorQuery | Promise<VectorQuery>;
```

#### Inherited from

`StandardQueryBase.inner`

## Methods

### addQueryVector()

```ts
addQueryVector(vector): VectorQuery
```

#### Parameters

* **vector**: [`IntoVector`](../type-aliases/IntoVector.md)

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### analyzePlan()

```ts
analyzePlan(distributedMetrics?): Promise<string>
```

Executes the query and returns the physical query plan annotated with runtime metrics.

This is useful for debugging and performance analysis, as it shows how the query was executed
and includes metrics such as elapsed time, rows processed, and I/O statistics.

For a hybrid query it runs the vector search and the full-text search and returns the
plan of each. It does not run the reranker.

#### Parameters

* **distributedMetrics?**: [`AnalyzePlanDistributedMetrics`](../type-aliases/AnalyzePlanDistributedMetrics.md)
    How distributed worker metrics are displayed for remote query plans.
    Defaults to `"aggregate"`.

#### Returns

`Promise`&lt;`string`&gt;

A query execution plan with runtime metrics for each step.

#### Example

```ts
import * as lancedb from "@lancedb/lancedb"

const db = await lancedb.connect("./.lancedb");
const table = await db.createTable("my_table", [
  { vector: [1.1, 0.9], id: "1" },
]);

const plan = await table.query().nearestTo([0.5, 0.2]).analyzePlan();

Example output (with runtime metrics inlined):
AnalyzeExec verbose=true, metrics=[]
 ProjectionExec: expr=[id@3 as id, vector@0 as vector, _distance@2 as _distance], metrics=[output_rows=1, elapsed_compute=3.292µs]
  Take: columns="vector, _rowid, _distance, (id)", metrics=[output_rows=1, elapsed_compute=66.001µs, batches_processed=1, bytes_read=8, iops=1, requests=1]
   CoalesceBatchesExec: target_batch_size=1024, metrics=[output_rows=1, elapsed_compute=3.333µs]
    GlobalLimitExec: skip=0, fetch=10, metrics=[output_rows=1, elapsed_compute=167ns]
     FilterExec: _distance@2 IS NOT NULL, metrics=[output_rows=1, elapsed_compute=8.542µs]
      SortExec: TopK(fetch=10), expr=[_distance@2 ASC NULLS LAST], metrics=[output_rows=1, elapsed_compute=63.25µs, row_replacements=1]
       KNNVectorDistance: metric=l2, metrics=[output_rows=1, elapsed_compute=114.333µs, output_batches=1]
        LanceScan: uri=/path/to/data, projection=[vector], row_id=true, row_addr=false, ordered=false, metrics=[output_rows=1, elapsed_compute=103.626µs, bytes_read=549, iops=2, requests=2]
```

#### Inherited from

`StandardQueryBase.analyzePlan`

***

### approxMode()

```ts
approxMode(approxMode): VectorQuery
```

Set the speed / accuracy tradeoff to use for approximate search

This currently affects RQ-quantized indexes, such as IVF_RQ, and
prefiltered search on HNSW indexes, where "fast" enables the ACORN
traversal. Other index types ignore this setting.

"fast" favors lower latency and may reduce recall, "normal" (the default)
uses the index's default balance, and "accurate" favors higher recall and
may increase latency.

#### Parameters

* **approxMode**: `"fast"` \| `"normal"` \| `"accurate"`

#### Returns

[`VectorQuery`](VectorQuery.md)

#### Example

```ts
table.vectorSearch([0.1, 0.2]).approxMode("fast").limit(10);
```

***

### batchReadahead()

```ts
batchReadahead(readahead): this
```

Set how many batches an Embedded scan decodes ahead of the reader.

Applies to the same calls and has the same limits as
[QueryBase#ioBufferSize](QueryBase.md#iobuffersize).

#### Parameters

* **readahead**: `undefined` \| `null` \| `number` \| `bigint`
    A positive number of batches, as a safe integer or a
    `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the default.

#### Returns

`this`

#### Inherited from

`StandardQueryBase.batchReadahead`

***

### batchSizeBytes()

```ts
batchSizeBytes(size): this
```

Set a target size in bytes for each batch an Embedded scan reads.

This is a soft target, not a hard cap. A scan still returns rows larger
than the target, and tables written with Lance file format 2.0 ignore
the setting and log a warning. The row limit from
`maxBatchLength` still applies, and a batch ends at whichever limit it
reaches first. Applies to the same calls and has the same limits as
[QueryBase#ioBufferSize](QueryBase.md#iobuffersize).

#### Parameters

* **size**: `undefined` \| `null` \| `number` \| `bigint`
    A positive number of bytes, as a safe integer or a
    `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the default.

#### Returns

`this`

#### Inherited from

`StandardQueryBase.batchSizeBytes`

***

### bypassVectorIndex()

```ts
bypassVectorIndex(): VectorQuery
```

Skip the vector index.

On an Embedded base-table search, disable `fastSearch` to scan eligible
vectors exhaustively. With fast search enabled, bypassing the index
returns no rows. An exact scan can provide ground truth for measuring
index recall.

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### column()

```ts
column(column): VectorQuery
```

Set the vector column to query

This controls which column is compared to the query vector supplied in
the call to

#### Parameters

* **column**: `string`

#### Returns

[`VectorQuery`](VectorQuery.md)

#### See

[Query#nearestTo](Query.md#nearestto)

This parameter must be specified if the table has more than one column
whose data type is a fixed-size-list of floats.

***

### distanceRange()

```ts
distanceRange(lowerBound?, upperBound?): VectorQuery
```

#### Parameters

* **lowerBound?**: `number`

* **upperBound?**: `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### distanceType()

```ts
distanceType(distanceType): VectorQuery
```

Set the distance metric to use

When performing a vector search we try and find the "nearest" vectors according
to some kind of distance metric.  This parameter controls which distance metric to
use.  See

#### Parameters

* **distanceType**: `"l2"` \| `"cosine"` \| `"dot"`

#### Returns

[`VectorQuery`](VectorQuery.md)

#### See

[IvfPqOptions.distanceType](../interfaces/IvfPqOptions.md#distancetype) for more details on the different
distance metrics available.

On an Embedded base-table search, Lance selects the first index configured
for the requested metric. Ordinary queries can fall back to an exact
scan. With `fastSearch` and index use enabled, the query fails if some
vector index covers current fragments on the column but the selected index
is missing or has no coverage. If no vector index covers current
fragments, fast search returns no rows.

Omit the metric to select the first index candidate. Set `fastSearch(false)`
to allow an exact scan with a metric the column supports.

***

### ef()

```ts
ef(ef): VectorQuery
```

Set the number of candidates to consider during the search

This argument is only used when the vector column has an HNSW index.
If there is no index then this value is ignored.

Increasing this value will increase the recall of your query but will
also increase the latency of your query. The default value is 1.5*limit.

#### Parameters

* **ef**: `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### execute()

```ts
protected execute(options?): AsyncGenerator<RecordBatch<any>, void, unknown>
```

Execute the query and return the results as an

#### Parameters

* **options?**: `Partial`&lt;[`QueryExecutionOptions`](../interfaces/QueryExecutionOptions.md)&gt;

#### Returns

`AsyncGenerator`&lt;`RecordBatch`&lt;`any`&gt;, `void`, `unknown`&gt;

#### See

 - AsyncIterator
of
 - RecordBatch.

By default, LanceDb will use many threads to calculate results and, when
the result set is large, multiple batches will be processed at one time.
This readahead is limited however and backpressure will be applied if this
stream is consumed slowly (this constrains the maximum memory used by a
single query)

#### Inherited from

`StandardQueryBase.execute`

***

### explainPlan()

```ts
explainPlan(verbose): Promise<string>
```

Generates an explanation of the query execution plan.

For a hybrid query it returns the plan of the vector search and the plan of the
full-text search. Combining and reranking their results is not part of either plan.

#### Parameters

* **verbose**: `boolean` = `false`
    If true, provides a more detailed explanation. Defaults to false.

#### Returns

`Promise`&lt;`string`&gt;

A Promise that resolves to a string containing the query execution plan explanation.

#### Example

```ts
import * as lancedb from "@lancedb/lancedb"
const db = await lancedb.connect("./.lancedb");
const table = await db.createTable("my_table", [
  { vector: [1.1, 0.9], id: "1" },
]);
const plan = await table.query().nearestTo([0.5, 0.2]).explainPlan();
```

#### Inherited from

`StandardQueryBase.explainPlan`

***

### fastSearch()

```ts
fastSearch(enabled?): this
```

Control whether this query skips unindexed data. Skipping it can make
search faster at the cost of missing rows that have not been indexed yet.

Without a call to this method, Enterprise uses the deployment default
and Embedded allows searching unindexed data. Use [Table#optimize](Table.md#optimize)
to index unindexed data.

#### Parameters

* **enabled?**: `boolean`
    Pass `false` to allow searching unindexed data.
    Defaults to `true` when called without an argument.

#### Returns

`this`

#### Example

```ts
const results = await table.vectorSearch(vector).fastSearch(false).toArray();
```

#### Inherited from

`StandardQueryBase.fastSearch`

***

### ~~filter()~~

```ts
filter(predicate): this
```

A filter statement to be applied to this query.

#### Parameters

* **predicate**: `string`

#### Returns

`this`

#### See

where

#### Deprecated

Use `where` instead

#### Inherited from

`StandardQueryBase.filter`

***

### fragmentReadahead()

```ts
fragmentReadahead(readahead): this
```

Set how many fragments an Embedded scan reads from storage at the same
time.

This also applies when the scan keeps storage order. Set it to `1` to
read one fragment at a time. Applies to the same calls and has the same
limits as [QueryBase#ioBufferSize](QueryBase.md#iobuffersize).

#### Parameters

* **readahead**: `undefined` \| `null` \| `number` \| `bigint`
    A positive number of fragments, as a safe integer or
    a `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the
    default.

#### Returns

`this`

#### Inherited from

`StandardQueryBase.fragmentReadahead`

***

### fullTextSearch()

```ts
fullTextSearch(query, options?): this
```

#### Parameters

* **query**: `string` \| [`FullTextQuery`](../interfaces/FullTextQuery.md)

* **options?**: `Partial`&lt;[`FullTextSearchOptions`](../interfaces/FullTextSearchOptions.md)&gt;

#### Returns

`this`

#### Inherited from

`StandardQueryBase.fullTextSearch`

***

### ignoredScalarIndices()

```ts
ignoredScalarIndices(names): this
```

Evaluate the filter without the named scalar indexes.

The conditions those indexes would answer stay in the filter and are
checked on the rows the rest of the plan selects, while other scalar
indexes are still used. This helps a filter that combines a selective
condition with a broad one: keep the index on the selective column and
skip the index on the broad one. The query returns the same rows either
way, with the same `fastSearch()` exception as
StandardQueryBase#useScalarIndex.

Each call replaces the names given before, and an empty list uses every
index again. A name that is not an index of the table is an error. This
option has no effect when `useScalarIndex(false)` is set.

Enterprise tables send the names with the request. A LanceDB Enterprise
server that does not support the option ignores it, uses every eligible
scalar index and does not check the names. On Enterprise, vector,
full-text and MinHash search prefilters accept the option but keep the
indexes the server plans. Queries routed through the RTE scanner (see
StandardQueryBase#useRTE) ignore it.

#### Parameters

* **names**: `string`[]
    Names of the scalar indexes to skip, as listed by
    `listIndices()`.

#### Returns

`this`

#### Example

```ts
const rows = await table
  .query()
  .where("task = 't42' AND ts < 1700000000")
  .ignoredScalarIndices(["ts_idx"])
  .toArray();
```

#### Inherited from

`StandardQueryBase.ignoredScalarIndices`

***

### ioBufferSize()

```ts
ioBufferSize(size): this
```

Set the most bytes an Embedded scan buffers from storage before it waits
for the reader to catch up.

This bounds the storage I/O buffer only, not the memory of the whole
process. The setting applies to `toArrow`, `toArray`, batch iteration,
`toResult`, `toPage`, `explainPlan`, `analyzePlan` and `outputSchema`.

Only Embedded base-table scans support it. On an Enterprise table the
query fails with `NotSupportedError` before any request is sent. On
a table with an RTE write spec the query fails the same way unless it
calls `useRTE(false)` to scan the base table.

#### Parameters

* **size**: `undefined` \| `null` \| `number` \| `bigint`
    A positive number of bytes, as a safe integer or a
    `bigint` up to 2^64 - 1. Pass `null` or `undefined` to use the default.

#### Returns

`this`

#### Example

```ts
const rows = await table.query().ioBufferSize(32 * 1024 * 1024).toArray();
```

#### Inherited from

`StandardQueryBase.ioBufferSize`

***

### limit()

```ts
limit(limit): this
```

Set the maximum number of results to return.

By default, a plain search has no limit.  If this method is not
called then every valid row from the table will be returned.

#### Parameters

* **limit**: `number`

#### Returns

`this`

#### Inherited from

`StandardQueryBase.limit`

***

### maxResults()

```ts
maxResults(maxResults): this
```

Cap the total number of rows emitted across all pages.

#### Parameters

* **maxResults**: `number`

#### Returns

`this`

#### Inherited from

`StandardQueryBase.maxResults`

***

### maximumNprobes()

```ts
maximumNprobes(maximumNprobes): VectorQuery
```

Set the maximum number of probes used.

This controls the maximum number of partitions that will be searched.  If this
number is greater than minimumNprobes then the excess partitions will _only_ be
searched if we have not found enough results.  This can be useful when there is
a narrow filter to allow these queries to spend more time searching and avoid
potential false negatives.

#### Parameters

* **maximumNprobes**: `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### minimumNprobes()

```ts
minimumNprobes(minimumNprobes): VectorQuery
```

Set the minimum number of probes used.

This controls the minimum number of partitions that will be searched.  This
parameter will impact every query against a vector index, regardless of the
filter.  See `nprobes` for more details.  Higher values will increase recall
but will also increase latency.

#### Parameters

* **minimumNprobes**: `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### nprobes()

```ts
nprobes(nprobes): VectorQuery
```

Set the number of partitions to search (probe)

The number of probes must be greater than 0.

This argument is only used when the vector column has an IVF PQ index.
If there is no index then this value is ignored.

The IVF stage of IVF PQ divides the input into partitions (clusters) of
related values.

The partition whose centroids are closest to the query vector will be
exhaustiely searched to find matches.  This parameter controls how many
partitions should be searched.

Increasing this value will increase the recall of your query but will
also increase the latency of your query. If this method is not called,
Lance's adaptive probe defaults are used.

For best results we recommend tuning this parameter with a benchmark against
your actual data to find the smallest possible value that will still give
you the desired recall.

The value is retained as `nprobes` through client and server request
construction. Lance sets both probe bounds to this value. Explicit minimum
or maximum settings can override their respective bounds.

#### Parameters

* **nprobes**: `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### offset()

```ts
offset(offset): this
```

Set the number of rows to skip before returning results.

This is useful for pagination.

#### Parameters

* **offset**: `number`

#### Returns

`this`

#### Throws

Error if `offset` is not an integer between 0 and 4294967295.

#### Inherited from

`StandardQueryBase.offset`

***

### orderBy()

```ts
orderBy(ordering): this
```

Sort the results by the specified column(s).

Hybrid search ranks its results by fused relevance and fails if a
nonempty ordering is set. Sort the returned rows instead.

#### Parameters

* **ordering**: [`ColumnOrdering`](../interfaces/ColumnOrdering.md) \| [`ColumnOrdering`](../interfaces/ColumnOrdering.md)[]

#### Returns

`this`

This query builder.

#### Inherited from

`StandardQueryBase.orderBy`

***

### orderedResults()

```ts
orderedResults(ordered): this
```

Require vector or full-text hits in rank order (the default).
Set false when you only need the selected rows and scores. The engine
may then return the hits in any order. Explicit sort keys take precedence.

#### Parameters

* **ordered**: `boolean`

#### Returns

`this`

#### Inherited from

`StandardQueryBase.orderedResults`

***

### outputSchema()

```ts
outputSchema(): Promise<Schema<any>>
```

Returns the schema of the output that will be returned by this query.

This can be used to inspect the types and names of the columns that will be
returned by the query before executing it.

#### Returns

`Promise`&lt;`Schema`&lt;`any`&gt;&gt;

An Arrow Schema describing the output columns.

#### Inherited from

`StandardQueryBase.outputSchema`

***

### pageToken()

```ts
pageToken(token): this
```

Resume a cursor-paginated query from the previous page's opaque token.

#### Parameters

* **token**: `string`

#### Returns

`this`

#### Inherited from

`StandardQueryBase.pageToken`

***

### paginate()

```ts
paginate(pageSize, options?): this
```

Enable snapshot-bound cursor pagination returning at most `pageSize` rows per page.

Execute paginated queries with [toPage](VectorQuery.md#topage) or [toResult](VectorQuery.md#toresult).
Cannot be combined with explicit [limit](VectorQuery.md#limit) or [offset](VectorQuery.md#offset);
use `options.maxResults` or [maxResults](VectorQuery.md#maxresults) for a total cap across pages.

#### Parameters

* **pageSize**: `number`

* **options?**

* **options.maxResults?**: `number`

* **options.pageToken?**: `string`

#### Returns

`this`

#### Inherited from

`StandardQueryBase.paginate`

***

### postfilter()

```ts
postfilter(): VectorQuery
```

Apply the filter after retrieving search candidates. For a hybrid query,
this filters both the vector and full-text candidates before reranking.

Vector and hybrid queries prefilter by default. A scalar index on the
filter columns can reduce prefiltering latency. Postfiltering can help when
the predicate is too complex for a scalar index or the column cannot be indexed.

Postfiltering can return fewer than `limit` results, including zero, when
the top candidates fail the filter. For vector search, this filtering
happens during the refine stage, so increasing [VectorQuery.refineFactor](VectorQuery.md#refinefactor)
can help recover matches.

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### queryParallelism()

```ts
queryParallelism(parallelism): VectorQuery
```

Set partition-search concurrency within each Embedded IVF index segment.

The default, null, preserves Lance's default. 0 selects its automatic
policy, which may choose sequential execution depending on the index. -1
uses the CPU pool size, 1 searches partitions sequentially, and values
greater than 1 enable partition-parallel search, capped by the execution
CPU budget. Values below -1 are rejected.

This controls how the selected IVF partitions are searched, not how many
are probed. It does not set the thread count for a brute-force scan
without an index. More concurrency may reduce latency but increase
resource use. Separate index segments can run concurrently.

LanceDB Enterprise, the shared batch IVF plan (used when searching several
query vectors at once) and RTE vector search reject any explicit value,
including 0, with a [NotSupportedError](NotSupportedError.md). Leave the option unset, or
pass null, to use their default scheduling.

#### Parameters

* **parallelism**: `null` \| `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

#### Example

```ts
table.vectorSearch([0.1, 0.2]).queryParallelism(4).limit(10);
```

***

### refineFactor()

```ts
refineFactor(refineFactor): VectorQuery
```

A multiplier to control how many additional rows are taken during the refine step

This argument is only used when the vector column has an IVF PQ index.
If there is no index then this value is ignored.

An IVF PQ index stores compressed (quantized) values.  They query vector is compared
against these values and, since they are compressed, the comparison is inaccurate.

This parameter can be used to refine the results.  It can improve both improve recall
and correct the ordering of the nearest results.

To refine results LanceDb will first perform an ANN search to find the nearest
`limit` * `refine_factor` results.  In other words, if `refine_factor` is 3 and
`limit` is the default (10) then the first 30 results will be selected.  LanceDb
then fetches the full, uncompressed, values for these 30 results.  The results are
then reordered by the true distance and only the nearest 10 are kept.

Note: there is a difference between calling this method with a value of 1 and never
calling this method at all.  Calling this method with any value will have an impact
on your search latency.  When you call this method with a `refine_factor` of 1 then
LanceDb still needs to fetch the full, uncompressed, values so that it can potentially
reorder the results.

Note: if this method is NOT called then the distances returned in the _distance column
will be approximate distances based on the comparison of the quantized query vector
and the quantized result vectors.  This can be considerably different than the true
distance between the query vector and the actual uncompressed vector.

#### Parameters

* **refineFactor**: `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### rerank()

```ts
rerank(reranker): VectorQuery
```

Apply a reranker to this vector or hybrid query.

#### Parameters

* **reranker**: [`Reranker`](../namespaces/rerankers/interfaces/Reranker.md)

#### Returns

[`VectorQuery`](VectorQuery.md)

***

### searchEffort()

```ts
searchEffort(searchEffort): VectorQuery
```

Set the initial IVF search effort to a finite value in [0, 1].

Efforts 0.1 and 0.25 target empirical mean partition-routing recall of
80% and 90% for L2, cosine and dot through k=100000. The probe budget
adapts to the metric and k. Hamming and larger k remain uncalibrated;
100000 is not an API limit. Remote queries also require server support.

The default, null, uses Auto (internally 0.5). Zero starts at the caller
minimum; one searches all partitions within the caller maximum. Later
probing may continue when too few candidates are found.
Any explicit effort, including 0.5, overrides nprobes in either call order.
Explicit minimum and maximum bounds still apply. This is not a recall
guarantee and does not change refinement or HNSW ef. The RTE LSM
scanner does not yet support this option.

#### Parameters

* **searchEffort**: `null` \| `number`

#### Returns

[`VectorQuery`](VectorQuery.md)

#### Example

```ts
table.vectorSearch([0.1, 0.2]).searchEffort(0.75).limit(10);
```

***

### select()

```ts
select(columns): this
```

Return only the specified columns.

By default a query will return all columns from the table.  However, this can have
a very significant impact on latency.  LanceDb stores data in a columnar fashion.  This
means we can finely tune our I/O to select exactly the columns we need.

As a best practice you should always limit queries to the columns that you need.  If you
pass in an array of column names then only those columns will be returned.

You can also use this method to create new "dynamic" columns based on your existing columns.
For example, you may not care about "a" or "b" but instead simply want "a + b".  This is often
seen in the SELECT clause of an SQL query (e.g. `SELECT a+b FROM my_table`).

To create dynamic columns you can pass in a Map<string, string | Expr>.  A column will be
returned for each entry in the map.  The key provides the name of the column.  The value is
an SQL string or an `Expr` that specifies how the column is calculated.  An `Expr` built
with `col` keeps the exact, case-sensitive column name.

For example, an SQL query might state `SELECT a + b AS combined, c`.  The equivalent
input to this method would be `new Map([["combined", "a + b"], ["c", "c"]])`.

Columns will always be returned in the order given, even if that order is different than
the order used when adding the data.

Note that you can pass in a `Record<string, string | Expr>` (e.g. an object literal). This
method uses `Object.entries` which should preserve the insertion order of the object.
However, object insertion order is easy to get wrong and `Map` is more foolproof.

#### Parameters

* **columns**: `string` \| `string`[] \| `Map`&lt;`string`, `string` \| [`Expr`](Expr.md)&gt; \| `Record`&lt;`string`, `string` \| [`Expr`](Expr.md)&gt;

#### Returns

`this`

#### Example

```ts
table.query().select(new Map([["combined", "a + b"], ["c", "c"]]));
table.query().select({ id: "id", doubled: col("unitPrice").mul(2) });
```

#### Inherited from

`StandardQueryBase.select`

***

### toArray()

```ts
toArray(options?): Promise<any[]>
```

Collect the results as an array of objects.

#### Parameters

* **options?**: `Partial`&lt;[`QueryExecutionOptions`](../interfaces/QueryExecutionOptions.md)&gt;

#### Returns

`Promise`&lt;`any`[]&gt;

#### Inherited from

`StandardQueryBase.toArray`

***

### toArrow()

```ts
toArrow(options?): Promise<Table<any>>
```

Collect the results as an Arrow

#### Parameters

* **options?**: `Partial`&lt;[`QueryExecutionOptions`](../interfaces/QueryExecutionOptions.md)&gt;

#### Returns

`Promise`&lt;`Table`&lt;`any`&gt;&gt;

#### See

ArrowTable.

Empty results retain the query's output schema.

#### Inherited from

`StandardQueryBase.toArrow`

***

### toPage()

```ts
toPage(options?): Promise<QueryPage>
```

Execute one page of a cursor-paginated query.

Requires StandardQueryBase#paginate to be configured on the query.

#### Parameters

* **options?**

* **options.timeoutMs?**: `number`

* **options.trackTotalHits?**: `number` \| `bigint` \| `boolean`

#### Returns

`Promise`&lt;[`QueryPage`](QueryPage.md)&gt;

#### Inherited from

`StandardQueryBase.toPage`

***

### toResult()

```ts
toResult(options?): Promise<QueryResult>
```

Stream one execution and read its metadata after successful exhaustion.
Tracking is off by default. Set `trackTotalHits` to `true` for an exact count
before offset and limit, or to a positive integer for a capped count.
At the cap, `totalHits.relation` is `"gte"`.

Embedded supports counts for unfiltered scans, scans with deterministic scalar
filters, and row-level full-text searches for a single term or a positive OR
of terms with supported prefilters. Requesting a count on an Enterprise table
or an unsupported query, such as vector or hybrid search, throws
`UnsupportedMetadataError`.

Counting can continue after the last data batch. Consume the iterator to EOF
or await `result.finish()` before calling `result.metadata()`.

#### Parameters

* **options?**

* **options.timeoutMs?**: `number`

* **options.trackTotalHits?**: `number` \| `bigint` \| `boolean`

#### Returns

`Promise`&lt;[`QueryResult`](QueryResult.md)&gt;

#### Example

```ts
const result = await table.query().limit(1).toResult({ trackTotalHits: 100n });
const hits = (await result.finish()).totalHits;
```

#### Inherited from

`StandardQueryBase.toResult`

***

### useRTE()

```ts
useRTE(enable): this
```

Control RTE read routing for this query.

By default (unset), when the table carries an RTE write spec (see
[Table#enableRTE](Table.md#enablerte)), reads are routed through the LSM scanner so
they also return data written via the `mergeInsert` LSM path that has not yet
been compacted into the base table (the active/frozen in-memory memtables and
the SSTables), deduplicated by primary key; a table without a spec
reads the base table.

#### Parameters

* **enable**: `boolean`
    `true` forces the LSM scanner and errors if the table has no
    RTE write spec. `false` bypasses the RTE and reads the base table only,
    even when a spec is present.
    Note: the LSM scanner does not support every query shape (e.g. reranking,
    hybrid search, `orderBy`). On an RTE table those shapes error unless
    `useRTE(false)` is set, because a base-only read would silently exclude
    un-compacted RTE data.

#### Returns

`this`

#### Inherited from

`StandardQueryBase.useRTE`

***

### useScalarIndex()

```ts
useScalarIndex(enabled): this
```

Control whether the filter may be evaluated with scalar indexes.

By default, an Embedded query uses a scalar index on a filtered column
when one is available. `useScalarIndex(false)` evaluates the filter by
scanning the column data instead, which can be faster for reads that
select a large share of the table, such as training-data loaders. The
query returns the same rows either way, with one exception: with
`fastSearch()` on a table that is only partly indexed, the scalar index
also limits results to indexed rows, so turning it off makes matching
unindexed rows visible as well. Turn off `fastSearch()` when comparing
the index with a scan. Vector and full-text search
indexes are not affected.

Enterprise tables send `useScalarIndex(false)` with the request. A
LanceDB Enterprise server that does not support the option ignores it and
uses every eligible scalar index, with the same results. On Enterprise,
vector, full-text and MinHash search prefilters accept the option but keep
the indexes the server plans. Queries routed through the RTE scanner (see
StandardQueryBase#useRTE) ignore it. To skip only some indexes,
use StandardQueryBase#ignoredScalarIndices.

#### Parameters

* **enabled**: `boolean` = `true`
    `false` evaluates the filter without scalar indexes.
    `true` (the default) keeps the default behavior.

#### Returns

`this`

#### Example

```ts
const rows = await table
  .query()
  .where("label = 'cat'")
  .useScalarIndex(false)
  .toArray();
```

#### Inherited from

`StandardQueryBase.useScalarIndex`

***

### where()

```ts
where(predicate): this
```

A filter statement to be applied to this query.

Full-text-only queries apply the filter before retrieving matches. Vector
and hybrid queries also prefilter by default. Call
[VectorQuery.postfilter](VectorQuery.md#postfilter) to filter their candidates after retrieval.

The filter may be an SQL query string or an expression built with `col`,
which preserves case-sensitive column names. For example:

#### Parameters

* **predicate**: `string` \| [`Expr`](Expr.md)

#### Returns

`this`

#### Examples

```ts
x > 10
y > 0 AND y < 100
x > 5 OR y = 'test'
```

```ts
table.query().where(col("firstName").eq("Alice"));
```

Filtering performance can often be improved by creating a scalar index
on the filter column(s).

Calling this multiple times combines the filters with a logical AND rather
than replacing the previous filter.

```ts
const results = await table
  .search("puppy", "fts")
  .where("category = 'pet'")
  .limit(1)
  .toArray();
```

#### Inherited from

`StandardQueryBase.where`

***

### withRowId()

```ts
withRowId(): this
```

Whether to return the row id in the results.

This column can be used to match results between different queries. For
example, to match results from a full text search and a vector search in
order to perform hybrid search.

#### Returns

`this`

#### Inherited from

`StandardQueryBase.withRowId`

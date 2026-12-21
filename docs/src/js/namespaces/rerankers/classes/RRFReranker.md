[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [rerankers](../README.md) / RRFReranker

# Class: RRFReranker

Reranks the results using the Reciprocal Rank Fusion (RRF) algorithm.

## Methods

### rerankFts()

```ts
rerankFts(query, results): Promise<RecordBatch<any>>
```

Score full-text search results by their one-based rank.

#### Parameters

* **query**: `string`

* **results**: `RecordBatch`&lt;`any`&gt;

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

***

### rerankHybrid()

```ts
rerankHybrid(
   query,
   vecResults,
   ftsResults): Promise<RecordBatch<any>>
```

#### Parameters

* **query**: `string`

* **vecResults**: `RecordBatch`&lt;`any`&gt;

* **ftsResults**: `RecordBatch`&lt;`any`&gt;

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

***

### rerankMultivector()

```ts
rerankMultivector(results, options): Promise<RecordBatch<any>>
```

Fuse ranked results from separate vector searches on the same table snapshot.
Pass one Arrow table or record batch per search. Fields must match,
including nullability. Use `.withRowId()` to include a UInt64 `_rowid`
column with no missing values.

Each row contributes once per list at its first one-based rank. Results
sort by descending `_relevance_score`, then ascending `_rowid`.
By default the first occurrence supplies each row's data. Pass
`{ deduplicate: false }` to keep every occurrence with its fused score.

#### Parameters

* **results**: readonly (`Table`&lt;`any`&gt; \| `RecordBatch`&lt;`any`&gt;)[]

* **options** = `{}`

* **options.deduplicate?**: `boolean`

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

#### Example

```ts
import { rerankers } from "@lancedb/lancedb";

const lists = await Promise.all(
  vectors.map(v => table.vectorSearch(v).withRowId().limit(10).toArrow()),
);
const reranker = await rerankers.RRFReranker.create();
const fused = await reranker.rerankMultivector(lists);
```

***

### rerankVector()

```ts
rerankVector(query, results): Promise<RecordBatch<any>>
```

Score vector search results by their one-based rank.

#### Parameters

* **query**: `string`

* **results**: `RecordBatch`&lt;`any`&gt;

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

***

### create()

```ts
static create(k): Promise<RRFReranker>
```

Creates an RRF reranker.

#### Parameters

* **k**: `number` = `60`
    The constant used in the RRF formula. Must be greater than 0 and
    finite as a 32-bit float (it is passed to the native reranker as an `f32`).
    `0`, and positive values that round to `0` as a 32-bit float (such as
    `1e-50`), are rejected; pass a positive `k` such as the default `60`.

#### Returns

`Promise`&lt;[`RRFReranker`](RRFReranker.md)&gt;

#### Throws

If `k` is not greater than 0 or is not finite as a 32-bit float.

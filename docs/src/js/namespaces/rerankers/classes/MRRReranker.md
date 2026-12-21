[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [rerankers](../README.md) / MRRReranker

# Class: MRRReranker

Reranks hybrid and multi-vector search results using Mean Reciprocal Rank (MRR).

Works with both Embedded and Enterprise tables because fusion runs
client-side after retrieval. Existing `_relevance_score`
columns are replaced.

## Methods

### rerankHybrid()

```ts
rerankHybrid(
   query,
   vecResults,
   ftsResults): Promise<RecordBatch<any>>
```

Combine vector and full-text search results using weighted Mean Reciprocal Rank.
Each row contributes `weight / rank` at its first one-based position in each leg.
Ties break deterministically by ascending `_rowid`.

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

Fuse ranked results from separate vector searches on the same table snapshot
using Mean Reciprocal Rank. Pass one Arrow table or record batch per search.
Fields must match, including nullability. Use `.withRowId()` to include a
non-null UInt64 `_rowid` column.

Each row contributes `1 / rank` once per list at its first one-based rank.
Scores are divided by `results.length` (ignoring `weightVector` and
`weightFts`) and sorted by descending `_relevance_score`, then ascending
`_rowid`. By default the first occurrence supplies each row's data. Pass
`{ deduplicate: false }` to keep every occurrence with its fused score.
When `returnScore` is `"relevance"`, `_distance` and `_score` are dropped.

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
const reranker = await rerankers.MRRReranker.create();
const fused = await reranker.rerankMultivector(lists);
```

***

### create()

#### create(options)

```ts
static create(options?): Promise<MRRReranker>
```

Create an MRR reranker with an options object.

##### Parameters

* **options?**: [`MRRRerankerOptions`](../interfaces/MRRRerankerOptions.md)

##### Returns

`Promise`&lt;[`MRRReranker`](MRRReranker.md)&gt;

##### Example

```ts
import { rerankers } from "@lancedb/lancedb";

const reranker = await rerankers.MRRReranker.create({
  weightVector: 0.7,
  weightFts: 0.3,
  returnScore: "all",
});
```

#### create(weightVector, weightFts, returnScore)

```ts
static create(
   weightVector?,
   weightFts?,
   returnScore?): Promise<MRRReranker>
```

Create an MRR reranker with positional parameters.

##### Parameters

* **weightVector?**: `number`
    Weight given to vector search results (between `0.0` and `1.0`, default `0.5`).

* **weightFts?**: `number`
    Weight given to full-text search results (between `0.0` and `1.0`, default `0.5`).

* **returnScore?**: [`MrrReturnScore`](../type-aliases/MrrReturnScore.md)
    `"relevance"` (default) or `"all"`.

##### Returns

`Promise`&lt;[`MRRReranker`](MRRReranker.md)&gt;

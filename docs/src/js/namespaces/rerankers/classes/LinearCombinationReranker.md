[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [rerankers](../README.md) / LinearCombinationReranker

# Class: LinearCombinationReranker

Reranks hybrid search results using a weighted linear combination of
inverted vector distances and full-text search scores.

## Methods

### rerankHybrid()

```ts
rerankHybrid(
   query,
   vecResults,
   ftsResults): Promise<RecordBatch<any>>
```

Combine vector and full-text search results using weighted linear combination.

#### Parameters

* **query**: `string`

* **vecResults**: `RecordBatch`&lt;`any`&gt;

* **ftsResults**: `RecordBatch`&lt;`any`&gt;

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

***

### create()

#### create(options)

```ts
static create(options?): Promise<LinearCombinationReranker>
```

Create a linear combination reranker with an options object.

##### Parameters

* **options?**: [`LinearCombinationRerankerOptions`](../interfaces/LinearCombinationRerankerOptions.md)

##### Returns

`Promise`&lt;[`LinearCombinationReranker`](LinearCombinationReranker.md)&gt;

##### Example

```ts
import { rerankers } from "@lancedb/lancedb";

const reranker = await rerankers.LinearCombinationReranker.create({
  weight: 0.7,
  fill: 1.0,
  returnScore: "all",
});
```

#### create(weight, fill, returnScore)

```ts
static create(
   weight?,
   fill?,
   returnScore?): Promise<LinearCombinationReranker>
```

Create a linear combination reranker with positional parameters.

##### Parameters

* **weight?**: `number`
    Weight given to the vector score (between 0 and 1, default `0.7`).

* **fill?**: `number`
    Penalty distance assigned when a result is missing from one leg (default `1.0`).

* **returnScore?**: [`LinearCombinationReturnScore`](../type-aliases/LinearCombinationReturnScore.md)
    `"relevance"` (default) or `"all"`.

##### Returns

`Promise`&lt;[`LinearCombinationReranker`](LinearCombinationReranker.md)&gt;

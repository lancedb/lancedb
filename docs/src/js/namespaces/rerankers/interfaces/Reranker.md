[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [rerankers](../README.md) / Reranker

# Interface: Reranker

Reranks vector, full-text, or hybrid search results.

## Methods

### outputSchema()?

```ts
optional outputSchema(input): Schema<any> | Promise<Schema<any>>
```

Declare the output fields for vector or full-text reranking. The default
keeps the input fields and appends a non-nullable Float32
`_relevance_score` field.

#### Parameters

* **input**: `Schema`&lt;`any`&gt;

#### Returns

`Schema`&lt;`any`&gt; \| `Promise`&lt;`Schema`&lt;`any`&gt;&gt;

***

### rerankFts()?

```ts
optional rerankFts(query, results): Promise<RecordBatch<any>>
```

Rerank one full-text result list using the original search query.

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

Combine the vector and full-text results of a hybrid search.

`_distance` and `_score` arrive normalized to the range 0 to 1, where a
`_distance` of 0 and a `_score` of 1 are best. Equal full-text scores all
become 1. Scores that differ by 0.0001 or more cover the whole range, so the
lowest one becomes 0. For a smaller spread, the best score becomes 1 and the
differences are divided by the largest absolute score or the spread,
whichever is greater, so typical scores all stay close to 1. Distances
follow the same rules, with the best one at 0.

A low `_score` marks the worst text match in the list, not a missing one, so
a fixed cutoff can treat similar queries differently.

#### Parameters

* **query**: `string`

* **vecResults**: `RecordBatch`&lt;`any`&gt;

* **ftsResults**: `RecordBatch`&lt;`any`&gt;

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

***

### rerankVector()?

```ts
optional rerankVector(query, results): Promise<RecordBatch<any>>
```

Rerank one vector result list. The query string is empty for vector queries.

#### Parameters

* **query**: `string`

* **results**: `RecordBatch`&lt;`any`&gt;

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

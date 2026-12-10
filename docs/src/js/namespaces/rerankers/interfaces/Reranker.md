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

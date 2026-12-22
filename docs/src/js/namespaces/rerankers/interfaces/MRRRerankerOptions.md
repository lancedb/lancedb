[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [rerankers](../README.md) / MRRRerankerOptions

# Interface: MRRRerankerOptions

Configuration options for [MRRReranker](../classes/MRRReranker.md).

## Properties

### returnScore?

```ts
optional returnScore: MrrReturnScore;
```

Which score columns to return: `"relevance"` (default) keeps only
`_relevance_score`, while `"all"` keeps `_distance`, `_score`, and
`_relevance_score`.

***

### weightFts?

```ts
optional weightFts: number;
```

Weight given to full-text search results (between `0.0` and `1.0`, default `0.5`).
`weightVector + weightFts` must equal `1.0` within `1e-6`.

***

### weightVector?

```ts
optional weightVector: number;
```

Weight given to vector search results (between `0.0` and `1.0`, default `0.5`).

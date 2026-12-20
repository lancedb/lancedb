[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [rerankers](../README.md) / LinearCombinationRerankerOptions

# Interface: LinearCombinationRerankerOptions

Configuration options for [LinearCombinationReranker](../classes/LinearCombinationReranker.md).

## Properties

### fill?

```ts
optional fill: number;
```

Penalty distance assigned when a result is missing from one leg (default `1.0`).

***

### returnScore?

```ts
optional returnScore: LinearCombinationReturnScore;
```

Which score columns to return: `"relevance"` (default) keeps only
`_relevance_score`, while `"all"` keeps `_distance`, `_score`, and
`_relevance_score`.

***

### weight?

```ts
optional weight: number;
```

Weight given to the vector score (between 0 and 1, default `0.7`).

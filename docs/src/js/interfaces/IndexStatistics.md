[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / IndexStatistics

# Interface: IndexStatistics

## Properties

### distanceType?

```ts
optional distanceType: string;
```

The type of the distance function used by the index. This is only
present for vector indices. Scalar and full text search indices do
not have a distance function.

***

### indexDomain?

```ts
optional indexDomain: "row_id" | "row_address" | "mixed";
```

The result domain across all segments. A mixed index contains both
row IDs and physical row addresses. Undefined if unavailable.

***

### indexType

```ts
indexType: string;
```

The type of the index

***

### numIndexedRows

```ts
numIndexedRows: number;
```

The number of rows indexed by the index

***

### numIndices?

```ts
optional numIndices: number;
```

The number of parts this index is split into.

***

### numUnindexedRows

```ts
numUnindexedRows: number;
```

The number of rows not indexed

[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / OptimizeIndicesOptions

# Interface: OptimizeIndicesOptions

Settings for index maintenance on LanceDB Embedded.

## Properties

### enablePartitionRebalancing?

```ts
optional enablePartitionRebalancing: boolean;
```

Allow IVF partition rebalancing with an explicit merge count. Defaults to false.

***

### indexNames?

```ts
optional indexNames: string[];
```

Names of the indices to update. Omit to update all indices.

***

### maxRowsPerSegment?

```ts
optional maxRowsPerSegment: number;
```

Positive safe-integer row limit for packing output segments. Unbounded by default.

***

### maxRowsPerTask?

```ts
optional maxRowsPerTask: number;
```

Positive safe-integer row limit for packing fragments into build tasks. Unbounded by default.

***

### maxRowsToConsolidate?

```ts
optional maxRowsToConsolidate: number;
```

Positive safe-integer physical row budget for merging at least two complete vector index segments, starting with the newest. Unset by default.

***

### numIndicesToMerge?

```ts
optional numIndicesToMerge: number;
```

Number of recent segments to merge, from 0 to 4294967295. Zero requests a new delta segment. Omit to let Lance select how to merge segments.

***

### numThreads?

```ts
optional numThreads: number;
```

Positive safe integer limiting parallel workers for index builds. This is not a process-wide thread limit.

***

### retrain?

```ts
optional retrain: boolean;
```

Retrain vector indices on the current data. Defaults to false.

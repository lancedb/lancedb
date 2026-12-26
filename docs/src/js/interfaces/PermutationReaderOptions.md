[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / PermutationReaderOptions

# Interface: PermutationReaderOptions

Options for opening a [PermutationReader](../classes/PermutationReader.md).

## Properties

### batchSize?

```ts
optional batchSize: number;
```

Maximum number of rows per streamed Arrow batch. Must be an integer in
`1..=4294967295`. Short batches may occur anywhere in the stream.
Defaults to `1024`.

***

### columns?

```ts
optional columns: readonly string[];
```

Distinct, non-empty column names to project in the given order.

When omitted, all ordinary columns are returned and internal ordering
columns are excluded. Pass `"_rowid"` explicitly to include row IDs.

***

### limit?

```ts
optional limit: number;
```

Maximum number of rows to expose after applying `offset`. Must be a
non-negative safe integer. Defaults to the remainder of the split.

***

### offset?

```ts
optional offset: number;
```

Zero-based offset into the selected split. Must be a non-negative safe
integer. Defaults to `0`.

***

### split?

```ts
optional split: string | number;
```

Zero-based split index or exact stored split name.

Defaults to `0`. Names are resolved against the plan's `split_names`
metadata and must match exactly one entry. Missing or malformed metadata,
unknown names, and ambiguous names fail with `InvalidInputError`.
Use a zero-based index to select a split whose name is duplicated.

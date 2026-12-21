[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / QueryPage

# Class: QueryPage

One materialized page returned by a cursor-paginated query.

Check [hasMore](QueryPage.md#hasmore) or [nextPageToken](QueryPage.md#nextpagetoken) (never `batches` length or
row count `< pageSize`) to detect whether additional pages exist.

## Properties

### batches

```ts
readonly batches: RecordBatch<any>[];
```

***

### metadata

```ts
readonly metadata: QueryMetadata;
```

***

### nextPageToken?

```ts
readonly optional nextPageToken: string;
```

***

### schema

```ts
readonly schema: Schema<any>;
```

## Accessors

### hasMore

```ts
get hasMore(): boolean
```

Whether another page can be fetched using [nextPageToken](QueryPage.md#nextpagetoken).

#### Returns

`boolean`

## Methods

### toArray()

```ts
toArray(): any[]
```

Return this page as an array of row objects.

#### Returns

`any`[]

***

### toArrow()

```ts
toArrow(): Table<any>
```

Return this page as an Arrow Table, preserving schema even when empty.

#### Returns

`Table`&lt;`any`&gt;

[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / QueryResult

# Class: QueryResult

One execution with pull-driven batches and final metadata.

## Implements

- `AsyncIterableIterator`&lt;`RecordBatch`&gt;

## Accessors

### batches

```ts
get batches(): AsyncIterableIterator<RecordBatch<any>>
```

#### Returns

`AsyncIterableIterator`&lt;`RecordBatch`&lt;`any`&gt;&gt;

## Methods

### \[asyncIterator\]()

```ts
asyncIterator: AsyncIterableIterator<RecordBatch<any>>
```

#### Returns

`AsyncIterableIterator`&lt;`RecordBatch`&lt;`any`&gt;&gt;

#### Implementation of

`AsyncIterableIterator.[asyncIterator]`

***

### close()

```ts
close(): Promise<void>
```

#### Returns

`Promise`&lt;`void`&gt;

***

### finish()

```ts
finish(): Promise<QueryMetadata>
```

#### Returns

`Promise`&lt;[`QueryMetadata`](../interfaces/QueryMetadata.md)&gt;

***

### metadata()

```ts
metadata(): QueryMetadata
```

Access the successful terminal metadata without polling the stream.

#### Returns

[`QueryMetadata`](../interfaces/QueryMetadata.md)

***

### next()

```ts
next(): Promise<IteratorResult<RecordBatch<any>, any>>
```

#### Returns

`Promise`&lt;`IteratorResult`&lt;`RecordBatch`&lt;`any`&gt;, `any`&gt;&gt;

#### Implementation of

`AsyncIterableIterator.next`

***

### return()

```ts
return(): Promise<IteratorResult<RecordBatch<any>, any>>
```

#### Returns

`Promise`&lt;`IteratorResult`&lt;`RecordBatch`&lt;`any`&gt;, `any`&gt;&gt;

#### Implementation of

`AsyncIterableIterator.return`

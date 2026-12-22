[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / RTEWriteSpec

# Interface: RTEWriteSpec

Specification enabling the realtime engine (RTE), which routes
`mergeInsert` through Lance's MemWAL LSM-style write path.

`specType` is `"bucket"`, `"identity"`, or `"unsharded"`. For `"bucket"`,
`column` and `numBuckets` are required; for `"identity"`, `column` is
required and must be a deterministic function of the unenforced primary
key (every row with a given primary key must always produce the same
`column` value, or upserts of that key can land in different shards and a
stale version can win).

## Properties

### column?

```ts
optional column: string;
```

Bucket and identity variants: the sharding column.

***

### maintainedIndexes?

```ts
optional maintainedIndexes: string[];
```

Indexes the RTE keeps up to date. Omit for every index the table has,
including ones created later. Pass `[]` for none.

***

### numBuckets?

```ts
optional numBuckets: number;
```

Bucket variant: the number of buckets, in `[1, 1024]`.

***

### specType

```ts
specType: "bucket" | "identity" | "unsharded";
```

One of `"bucket"`, `"identity"`, or `"unsharded"`.

***

### writerConfigDefaults?

```ts
optional writerConfigDefaults: Record<string, string>;
```

Default `ShardWriter` configuration recorded in the MemWAL index.
If the writer rejects `max_wal_flush_interval_ms`, omit the key for the
100 ms default or set it to an integer string from `"1"` to `"60000"`.
The timer is required even when `durable_write` is false.

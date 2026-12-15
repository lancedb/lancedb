[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / LanceReadParams

# Interface: LanceReadParams

Lance read parameters for opening a table on LanceDB Embedded connections.

Configures per-table cache sizes in bytes. Set a cache size to `0` to
disable that cache. Throws an unsupported error when set on LanceDB
Enterprise connections.

## Properties

### indexCacheSizeBytes?

```ts
optional indexCacheSizeBytes: number;
```

Size of the index cache in bytes. Must be a non-negative integer; `0` disables the cache.

***

### metadataCacheSizeBytes?

```ts
optional metadataCacheSizeBytes: number;
```

Size of the metadata cache in bytes. Must be a non-negative integer; `0` disables the cache.

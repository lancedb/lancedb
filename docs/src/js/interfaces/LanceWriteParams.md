[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / LanceWriteParams

# Interface: LanceWriteParams

Lance write parameters for table creation on LanceDB Embedded connections.

Configures file and row group sizing for the initial write during `createTable`.
Does not persist to later `table.add` calls or `createEmptyTable` writes, and
throws an unsupported error when set on LanceDB Enterprise connections.

## Properties

### maxBytesPerFile?

```ts
optional maxBytesPerFile: number;
```

Soft maximum size in bytes per Lance data file. Must be a positive integer.

***

### maxRowsPerFile?

```ts
optional maxRowsPerFile: number;
```

Maximum number of rows per Lance data file. Must be a positive integer up to 4294967295.

***

### maxRowsPerGroup?

```ts
optional maxRowsPerGroup: number;
```

Maximum number of rows per row group within a data file. Must be a positive integer.

[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / OpenTableOptions

# Interface: OpenTableOptions

## Properties

### allowExternalBlobOutsideBases?

```ts
optional allowExternalBlobOutsideBases: boolean;
```

Allow reading unregistered external blob references (`base_id = 0`) and
ungranted storage bases from trusted legacy tables.

Prefer [OpenTableOptions.baseStoreParams](OpenTableOptions.md#basestoreparams) for tables with registered
storage bases. Not supported for LanceDB Enterprise connections.

***

### baseStoreParams?

```ts
optional baseStoreParams: Record<string, Record<string, string>>;
```

Explicit external storage prefix grants and independent storage options
for shallow clones or multi-base tables.

Unlike [OpenTableOptions.storageOptions](OpenTableOptions.md#storageoptions), each entry applies only
to its matching base prefix and never inherits primary table credentials.
Not supported for LanceDB Enterprise connections.

***

### branch?

```ts
optional branch: string;
```

Open the table scoped to this branch instead of the default branch.

Reads and writes on the returned table operate in the branch's context.

***

### ~~indexCacheSize?~~

```ts
optional indexCacheSize: number;
```

Set the size of the index cache to an integer from 0 to 4294967295 entries.

#### Deprecated

Use session-level cache configuration instead.
Create a Session with custom cache sizes and pass it to the connect() function.

The exact meaning of an "entry" will depend on the type of index:
- IVF: there is one entry for each IVF partition
- BTREE: there is one entry for the entire index

This cache applies to the entire opened table, across all indices.
Setting this value higher will increase performance on larger datasets
at the expense of more RAM. Setting this creates an independent
table-scoped cache instead of sharing the connection's `Session`
caches; omit it to retain aggregate cache budgeting across tables.

***

### readParams?

```ts
optional readParams: LanceReadParams;
```

Lance read parameters for opening the table (Embedded only).

***

### storageOptions?

```ts
optional storageOptions: Record<string, string>;
```

Configuration for object storage.

Options already set on the connection will be inherited by the table,
but can be overridden here.

The available options are described at https://docs.lancedb.com/storage/

***

### version?

```ts
optional version: number;
```

Open the table pinned to this version, producing a read-only view.

Composes with [OpenTableOptions.branch](OpenTableOptions.md#branch): when both are set, opens
that branch at the version; otherwise opens `main` at the version. Call
`checkoutLatest` to return to a writable state.

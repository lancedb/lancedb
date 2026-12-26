[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / CreateTableOptions

# Interface: CreateTableOptions

## Properties

### allowExternalBlobOutsideBases?

```ts
optional allowExternalBlobOutsideBases: boolean;
```

Allow writing external blob URIs whose path falls outside the connection's
registered `base_paths`. Defaults to `false`.

Note: This stores a URI reference rather than copying blob bytes; the
referenced object must remain accessible at that URI when reading later.

#### Example

```ts
const db = await lancedb.connect("/path/to/db");
await db.createTable("docs", data, {
  allowExternalBlobOutsideBases: true,
});
const tbl = await db.openTable("docs", undefined, {
  allowExternalBlobOutsideBases: true,
});
```

***

### ~~dataStorageVersion?~~

```ts
optional dataStorageVersion: string;
```

The version of the data storage format to use.

The default is `stable`.
Set to "legacy" to use the old format.

#### Deprecated

Pass `new_table_data_storage_version` to storageOptions instead.

***

### embeddingFunction?

```ts
optional embeddingFunction: EmbeddingFunctionConfig;
```

***

### ~~enableV2ManifestPaths?~~

```ts
optional enableV2ManifestPaths: boolean;
```

Use the new V2 manifest paths. These paths provide more efficient
opening of datasets with many versions on object stores.  WARNING:
turning this on will make the dataset unreadable for older versions
of LanceDB (prior to 0.10.0). To migrate an existing dataset, instead
use the LocalTable#migrateManifestPathsV2 method.

#### Deprecated

Pass `new_table_enable_v2_manifest_paths` to storageOptions instead.

***

### existOk

```ts
existOk: boolean;
```

If this is true and the table already exists and the mode is "create"
then no error will be raised.

***

### mode

```ts
mode: "overwrite" | "create" | "exist_ok";
```

The mode to use when creating the table.

If this is set to "create" and the table already exists then either
an error will be thrown or, if existOk is true, then nothing will
happen.  Any provided data will be ignored.

If this is set to "overwrite" then any existing table will be replaced.

If this is set to "exist_ok" then an existing table is opened and any
provided data is ignored.

***

### schema?

```ts
optional schema: SchemaLike;
```

The schema of the new table.

If the data is an Arrow table, its columns keep the types they have there,
also if this schema declares others.  Build the Arrow columns with the types
you want to store.  There are two exceptions.  Binary and string columns that
this schema declares with `blob` or `makeJsonField` become blob and JSON
columns, also in a `Struct` or a `List`, but not in a `LargeList`, a
`FixedSizeList` or a `Map`.  A JSON column needs valid JSON text; declare
plain text as `Utf8`.  A vector column whose missing vectors an embedding
function fills in can be converted to a `FixedSizeList`.  Arrays of records
are converted to this schema: a field that no record sets is null, and a
struct that a record leaves out gets null children.  Pass `null` for an
optional struct whose children are not nullable.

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

### writeParams?

```ts
optional writeParams: LanceWriteParams;
```

Lance write parameters for the initial table creation write (Embedded only).

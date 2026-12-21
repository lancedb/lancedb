[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / VersionTransaction

# Interface: VersionTransaction

The transaction behind one table version.

## Properties

### timestamp

```ts
timestamp: Date;
```

When the version was committed, as `listVersions()` reports it.

***

### transaction?

```ts
optional transaction: TableDeltaTransaction;
```

`undefined` when the version recorded no transaction.

***

### version

```ts
version: number;
```

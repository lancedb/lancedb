[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / FunctionProvenanceOptions

# Interface: FunctionProvenanceOptions

Table snapshot and stable row IDs to look up.

## Properties

### rowIds?

```ts
optional rowIds: bigint[];
```

Stable IDs in request order. Omit for all live rows on a small table.

***

### version?

```ts
optional version: number | bigint;
```

An exact table version. Defaults to the table handle's read version.

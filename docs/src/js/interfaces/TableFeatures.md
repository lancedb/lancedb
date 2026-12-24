[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / TableFeatures

# Interface: TableFeatures

The features that a table has enabled.

## Properties

### features

```ts
features: string;
```

The enabled features relative to the nearest edition, such as
`16 +stable_row_ids`.

***

### fileVersion

```ts
fileVersion: string;
```

The data file version that writes use by default, such as `2.2`.

***

### minLanceVersion?

```ts
optional minLanceVersion: string;
```

The first Lance version that supports every enabled feature, such as `16.0`.
The data file version can require a newer one. Not set when a feature is
unreleased, or unknown to the Lance version that read the table.

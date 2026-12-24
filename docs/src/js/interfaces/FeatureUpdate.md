[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / FeatureUpdate

# Interface: FeatureUpdate

A change to the features of a table.

## Properties

### disable?

```ts
optional disable: string[];
```

Features to disable. This fails for a feature that the table still uses,
that belongs to its edition, or that can never be disabled.

***

### edition?

```ts
optional edition: string;
```

The edition to move to. Extra features that the table has are kept.

***

### enable?

```ts
optional enable: string[];
```

Features to enable. Features they depend on are enabled too.

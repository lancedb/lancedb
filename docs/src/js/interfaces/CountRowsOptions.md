[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / CountRowsOptions

# Interface: CountRowsOptions

How [Table#countRows](../classes/Table.md#countrows) evaluates its filter.

The options plan the filter the same way `Query.useScalarIndex` and
`Query.ignoredScalarIndices` plan a query's filter. The count is the same
either way.

## Properties

### ignoredScalarIndices?

```ts
optional ignoredScalarIndices: string[];
```

Evaluate the filter without these scalar indexes. A name that is not an
index of the table is an error.

***

### useScalarIndex?

```ts
optional useScalarIndex: boolean;
```

`false` evaluates the filter without scalar indexes.

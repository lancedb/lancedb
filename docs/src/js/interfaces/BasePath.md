[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / BasePath

# Interface: BasePath

A storage base registered on a table.

## Properties

### id?

```ts
optional id: number;
```

The base ID. Omit it when registering a base to let Lance assign one.

***

### isDatasetRoot?

```ts
optional isDatasetRoot: boolean;
```

Whether the URI points to a dataset root. Defaults to false.

***

### name?

```ts
optional name: string;
```

Optional alias.

***

### path

```ts
path: string;
```

Full URI of the base.

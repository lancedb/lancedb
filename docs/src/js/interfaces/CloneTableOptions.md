[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / CloneTableOptions

# Interface: CloneTableOptions

Options for cloning a table.

## Properties

### existOk?

```ts
optional existOk: boolean;
```

Return the existing target table unchanged instead of failing with a
duplicate-name error. Defaults to false.

***

### isShallow?

```ts
optional isShallow: boolean;
```

Whether to perform a shallow clone (true) or deep clone (false).
Defaults to true.

***

### sourceTag?

```ts
optional sourceTag: string;
```

The tag of the source table to clone.

***

### sourceVersion?

```ts
optional sourceVersion: number;
```

The version of the source table to clone.

***

### targetNamespacePath?

```ts
optional targetNamespacePath: string[];
```

The namespace path for the target table (defaults to root namespace).

[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / FunctionValueProvenance

# Interface: FunctionValueProvenance

One stable ID with producer details only when its status is known.

## Properties

### jobId?

```ts
optional jobId: string;
```

***

### manifestDigest?

```ts
optional manifestDigest: string;
```

***

### objectId?

```ts
optional objectId: string;
```

***

### publishedVersion?

```ts
optional publishedVersion: bigint;
```

***

### rowId

```ts
rowId: bigint;
```

***

### sourceVersion?

```ts
optional sourceVersion: bigint;
```

***

### status

```ts
status: "unknown" | "known" | "row_not_found";
```

***

### version?

```ts
optional version: string;
```

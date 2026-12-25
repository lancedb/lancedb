[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / IntoVector

# Type Alias: IntoVector

```ts
type IntoVector:
  | Float32Array
  | Float64Array
  | Uint8Array
  | ArrayBufferView & ArrayLike<number> & object
  | number[]
  | Promise<
  | Float32Array
  | Float64Array
  | Uint8Array
  | ArrayBufferView & ArrayLike<number> & object
  | number[]>;
```

A query vector or a promise that resolves to one, including native Float16Array views.

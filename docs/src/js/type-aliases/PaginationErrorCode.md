[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / PaginationErrorCode

# Type Alias: PaginationErrorCode

```ts
type PaginationErrorCode:
  | "invalid_token"
  | "snapshot_expired"
  | "snapshot_mismatch"
  | "query_mismatch"
  | "unsupported";
```

Machine-readable error codes for cursor-based snapshot pagination failures.

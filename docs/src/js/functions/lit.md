[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / lit

# Function: lit()

```ts
function lit(value): Expr
```

Create a string or numeric literal. Unsafe integers are represented as Float64.
Pass a bigint to keep every digit of a 64-bit integer.

## Parameters

* **value**: `string` \| `number` \| `bigint`

## Returns

[`Expr`](../classes/Expr.md)

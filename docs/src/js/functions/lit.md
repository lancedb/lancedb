[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / lit

# Function: lit()

```ts
function lit(value): Expr
```

Create a string, numeric or date literal. Unsafe integers are represented as
Float64. Pass a bigint to keep every digit of a 64-bit integer.

A Date is compared as an instant, whatever timezone the column has. A column
without a timezone holds UTC, which is how a Date is written to it.

## Parameters

* **value**: `string` \| `number` \| `bigint` \| `Date`

## Returns

[`Expr`](../classes/Expr.md)

## Example

```ts
table.query().where(col("createdAt").gte(new Date("2026-01-09")));
```

[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / col

# Function: col()

```ts
function col(name): Expr
```

Reference a column by its exact, case-sensitive name.

A name containing `.` is read as a path into nested struct fields. Wrap a
segment in backticks when the field name itself contains a dot.

## Parameters

* **name**: `string`

## Returns

[`Expr`](../classes/Expr.md)

## Example

```ts
import { col } from "@lancedb/lancedb";
const nested = col("metadata.page").gt(3);
const dottedLeaf = col("parent.`leaf.name`").isNotNull();
```

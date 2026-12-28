[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / ScannableOptions

# Interface: ScannableOptions

Pass options to the Scannable constructors as a plain object, such as `{ numRows: 100 }`.

## Properties

### numRows?

```ts
optional numRows: number;
```

Non-negative safe integer row count hint. Not checked against the stream.

***

### rescannable?

```ts
optional rescannable: boolean;
```

Whether the source can be scanned more than once. Defaults to `true` for
`fromTable` / `fromFactory` and `false` for `fromIterable` /
`fromRecordBatchReader`.

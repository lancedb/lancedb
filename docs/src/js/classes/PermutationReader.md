[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / PermutationReader

# Class: PermutationReader

Reads rows or fixed-length windows from a pinned permutation plan in
training order as Apache Arrow record batches.

For a fixed-length plan, each output row is one window. Each projected
column is an Arrow fixed-size list containing the base rows' values in
order. Ordinary string and binary columns become lists of `LargeUtf8`
and `LargeBinary` values. Use Python or Rust to read plans with per-column
window offsets.

The plan table must be Embedded. The base table can be Embedded or
Enterprise. Opening a reader pins the plan's current visible snapshot
without calling checkout on the caller's base handle. When the plan records
`base_version` (and optional `base_branch`), reads resolve against that
snapshot; legacy plans without `base_version` read from the supplied base
handle as-is.

Callers must pass the matching base table; plan metadata does not prove
base identity. Retained versions must remain available on the base table.
For single-row plans, the first non-empty [takeOffsets](PermutationReader.md#takeoffsets) call caches
the row IDs (roughly 8 bytes per position before allocation overhead).
For fixed-length plans, `read()` and `takeOffsets()` share a cache of
window starts for the configured split, offset, and limit.

## Example

```ts
import { PermutationReader, permutationBuilder } from "@lancedb/lancedb";

await permutationBuilder(base)
  .splitSequential({ counts: [6, 2], splitNames: ["train", "validation"] })
  .persist(db, "training_order")
  .execute();

const plan = await db.openTable("training_order");
const reader = await PermutationReader.fromTables(base, plan, {
  split: "train",
  columns: ["id", "label"],
  offset: 1,
  limit: 5,
  batchSize: 2,
});
console.log(reader.countRows(), reader.schema().fields);
for await (const batch of reader.read()) {
  console.log(batch.numRows);
}
const sample = await reader.takeOffsets([2, 0, 2]);
console.log(sample.getChild("id")?.toArray());
```

## Methods

### countRows()

```ts
countRows(): bigint
```

Exact number of output rows after applying the split, offset, and limit.

#### Returns

`bigint`

***

### read()

```ts
read(): AsyncGenerator<RecordBatch<any>, void, unknown>
```

Stream the selected output rows as Apache Arrow record batches.

Each call starts reading on first pull. Breaking early or throwing in
the consumer releases the underlying native stream and leaves this reader
reusable. A reader with zero output rows yields no batches.

#### Returns

`AsyncGenerator`&lt;`RecordBatch`&lt;`any`&gt;, `void`, `unknown`&gt;

***

### schema()

```ts
schema(): Schema<any>
```

Projected Arrow output schema resolved when the reader was opened.

#### Returns

`Schema`&lt;`any`&gt;

***

### takeOffsets()

```ts
takeOffsets(offsets): Promise<RecordBatch<any>>
```

Gather output rows at the given zero-based positions, preserving input
order and duplicates. For a fixed-length plan, each position selects a
whole window.

Passing `[]` returns a zero-row batch with the projected schema. Any offset
outside `[0, countRows())` rejects the entire request with
`InvalidInputError`.

#### Parameters

* **offsets**: readonly `number`[]
    Non-negative safe integer positions after applying the reader's offset and limit.

#### Returns

`Promise`&lt;`RecordBatch`&lt;`any`&gt;&gt;

A single Arrow record batch containing the requested rows.

***

### fromTables()

```ts
static fromTables(
   base,
   plan,
   options?): Promise<PermutationReader>
```

Open a pinned reader over a base table and an Embedded permutation plan.

#### Parameters

* **base**: [`Table`](Table.md)
    The source Embedded or Enterprise table matching the plan.

* **plan**: [`Table`](Table.md)
    The Embedded permutation plan table.

* **options?**: [`PermutationReaderOptions`](../interfaces/PermutationReaderOptions.md)
    Split, projection, window, and batch size configuration.

#### Returns

`Promise`&lt;[`PermutationReader`](PermutationReader.md)&gt;

A reader bound to the pinned plan snapshot and resolved projection.

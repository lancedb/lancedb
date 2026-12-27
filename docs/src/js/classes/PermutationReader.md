[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / PermutationReader

# Class: PermutationReader

Reads rows from a pinned permutation plan in training order as Apache Arrow
record batches.

The plan table must be Embedded. The base table can be Embedded or
Enterprise. Opening a reader pins the plan's current visible snapshot
without calling checkout on the caller's base handle. When the plan records
`base_version` (and optional `base_branch`), reads resolve against that
snapshot; legacy plans without `base_version` read from the supplied base
handle as-is.

Callers must pass the matching base table. Reads fail with
`SnapshotVerificationError` if it is found to have been dropped and created
again, or moved to a different location, since the plan was built. Reads are
pinned by version only if the plan or server does not identify the snapshot, or
if the plan was built from a table opened directly and is read through a
server, or the other way round. Retained versions must remain available on
the base table.
Streaming does not cache window row IDs. The first non-empty
[takeOffsets](PermutationReader.md#takeoffsets) call caches the window's row IDs (roughly 8 bytes per
position before allocation overhead) and later calls reuse that cache.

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

Exact number of rows in the configured split and window.

#### Returns

`bigint`

***

### read()

```ts
read(): AsyncGenerator<RecordBatch<any>, void, unknown>
```

Stream the configured window as Apache Arrow record batches.

Each call starts a new scan on first pull. Breaking early or throwing in
the consumer releases the underlying native stream and leaves this reader
reusable. Zero-row windows yield no batches.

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

Gather rows at the given zero-based window offsets, preserving input order
and duplicates.

Passing `[]` returns a zero-row batch with the projected schema. Any offset
outside `[0, countRows())` rejects the entire request with
`InvalidInputError`.

#### Parameters

* **offsets**: readonly `number`[]
    Non-negative safe integer positions within this window.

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

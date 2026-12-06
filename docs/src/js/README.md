**@lancedb/lancedb** • [**Docs**](globals.md)

***

# LanceDB JavaScript SDK

LanceDB is the data platform for multimodal AI. Curate, transform, train on and search
your data, all in one table. It is built on the open [Lance format](https://lance.org) and
runs from a laptop to petabytes.

- **Curate**: filter, sample, merge and delete rows; tag and time-travel versions.
- **Transform**: add and backfill feature columns without rewriting the table.
- **Train**: stream shuffled, split batches into your training loop.
- **Search**: vector, full-text and hybrid search with SQL filters.

Every Lance dataset is already a LanceDB table:

```ts
const db = await lancedb.connect("/data");
const tbl = await db.openTable("frames"); // opens /data/frames.lance
```

Docs: https://docs.lancedb.com

## Installation

```bash
npm install @lancedb/lancedb
```

This will download the appropriate native library for your platform. We currently
support:

- Linux (x86_64 and aarch64 on glibc and musl)
- macOS (Apple silicon / arm64)
- Windows (x86_64 and aarch64)

## Usage

### Basic Example

```javascript
import * as lancedb from "@lancedb/lancedb";
const db = await lancedb.connect("data/sample-lancedb");
const table = await db.createTable("my_table", [
  { id: 1, vector: [0.1, 1.0], item: "foo", price: 10.0 },
  { id: 2, vector: [3.9, 0.5], item: "bar", price: 20.0 },
]);
const results = await table.vectorSearch([0.1, 0.3]).limit(20).toArray();
console.log(results);
```

The [quickstart](https://docs.lancedb.com/quickstart/) contains more complete examples.

## Development

See [CONTRIBUTING.md](_media/CONTRIBUTING.md) for information on how to contribute to LanceDB.

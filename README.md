<div align="center">

<img src="docs/src/assets/lancedb.png" alt="LanceDB" width="50%">

# The data platform for multimodal AI

**Curate, transform, train on and search your data, all in one table.<br>
Built on the open [Lance format](https://lance.org), it runs from a laptop to petabytes.**

[![PyPI](https://img.shields.io/pypi/v/lancedb?label=pypi&color=645cfb)](https://pypi.org/project/lancedb/)
[![npm](https://img.shields.io/npm/v/@lancedb/lancedb?label=npm&color=645cfb)](https://www.npmjs.com/package/@lancedb/lancedb)
[![crates.io](https://img.shields.io/crates/v/lancedb?label=crates.io&color=645cfb)](https://crates.io/crates/lancedb)

[**Docs**](https://docs.lancedb.com) ✦ [**Quickstart**](https://docs.lancedb.com/quickstart) ✦ [**Blog**](https://blog.lancedb.com/) ✦ [**Discord**](https://discord.gg/zMM32dvNtd) ✦ [**X**](https://twitter.com/lancedb)

</div>

<br>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/src/assets/readme/pipeline-dark.svg">
  <img alt="Your data (images, video, audio, text, embeddings) flows through four stages: Curate, Transform, Train and Search. All four run on one LanceDB table, stored in the open Lance format on local disk or object storage." src="docs/src/assets/readme/pipeline-light.svg" width="100%">
</picture>

## Quickstart

```shell
pip install lancedb
```

One table, the whole pipeline:

```python
import lancedb
import torch
from lancedb.streaming import StreamingDataset

db = lancedb.connect("./data")              # a local folder or s3://bucket/path
tbl = db.create_table("images", data)       # or db.open_table("images") for an existing images.lance

# Curate: drop low-quality rows
tbl.delete("width < 256 OR caption IS NULL")

# Transform: add a feature column without rewriting the image bytes
tbl.add_columns({"aspect_ratio": "CAST(width AS FLOAT) / height"})

# Train: pin this version, then stream shuffled batches into PyTorch
tbl.tags.create("train-v1", tbl.version)
loader = torch.utils.data.DataLoader(StreamingDataset(tbl, shuffle_seed=42), batch_size=64)

# Search: find similar images, filtered on the new feature
hits = tbl.search(query_embedding).where("aspect_ratio > 1.5").limit(10).to_pandas()
```

## What you can do

| | | |
|---|---|---|
| **Curate** | Filter, sample, merge and delete rows. Tag and time-travel versions, so every experiment is reproducible. | [Curation →](https://docs.lancedb.com/curation) |
| **Transform** | Add and backfill feature columns without rewriting the table, even when it holds images, video and embeddings. | [Feature engineering →](https://docs.lancedb.com/feature-engineering) |
| **Train** | Stream shuffled, split batches straight into PyTorch with `StreamingDataset` and `Permutation`. | [Training →](https://docs.lancedb.com/training/data-loading) |
| **Search** | Vector, full-text and hybrid search with SQL filters, over billions of rows. | [Search →](https://docs.lancedb.com/search/vector-search) |

Store images, video, audio, text and embeddings next to their metadata, in the same table.

## Already have a Lance dataset?

LanceDB Embedded opens it in place, with no copy or conversion. Connect to the parent folder and open the table by its folder name, without `.lance`:

```python
db = lancedb.connect("/data")
tbl = db.open_table("frames")   # opens /data/frames.lance
```

If the folder doesn't end in `.lance`, or its name has characters a table name can't use (only letters, numbers, `_`, `-` and `.` are allowed), pass the path instead:

```python
tbl = db.open_table("frames", location="s3://bucket/datasets/frames")
```

LanceDB Enterprise imports an existing Lance dataset with one `CREATE TABLE AS SELECT`. See [Import datasets](https://docs.lancedb.com/ingestion/import).

## LanceDB and Lance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/src/assets/readme/lance-vs-lancedb-dark.svg">
  <img alt="lancedb is the data platform: use it for the pipeline. pylance is the Lance format's own low-level library. Both read and write the same Lance files: /data/clips.lance is lancedb.connect('/data').open_table('clips')." src="docs/src/assets/readme/lance-vs-lancedb-light.svg" width="100%">
</picture>

[Lance](https://lance.org) is the open, columnar file format. `lancedb` is the data platform built on it: use it to curate, transform, train on and search your data. `pylance` (`import lance`) is the format's own low-level library. Both read and write the same files.

## Embedded and Enterprise

- **LanceDB Embedded** is open source (Apache 2.0) and runs inside your application process. Your data lives on local disk or in object storage.
- **LanceDB Enterprise** adds distributed indexing, search and jobs, SQL, computed columns and near-duplicate detection at production scale.

See [Embedded vs Enterprise](https://docs.lancedb.com/basics/embedded-vs-enterprise).

## Integrations

PyTorch · Pandas · Polars · DuckDB · Apache Arrow · [LeRobot](https://docs.lancedb.com/integrations/lerobotdataset) · [FiftyOne](https://docs.lancedb.com/integrations/data/voxel51) · dlt · [LangChain](https://docs.lancedb.com/integrations/ai/langchain) · [LlamaIndex](https://docs.lancedb.com/integrations/ai/llamaIndex) and more in the [integrations docs](https://docs.lancedb.com/integrations).

## SDKs

| Language | Install | Reference |
|---|---|---|
| Python | `pip install lancedb` | [Python SDK](https://lancedb.github.io/lancedb/python/python/) |
| TypeScript | `npm i @lancedb/lancedb` | [TypeScript SDK](https://lancedb.github.io/lancedb/js/globals/) |
| Rust | `cargo add lancedb` | [docs.rs](https://docs.rs/lancedb/latest/lancedb/) |
| REST | n/a | [REST API](https://docs.lancedb.com/api-reference/rest) |

## Contributing

Contributions are welcome. Browse the [GitHub issues](https://github.com/lancedb/lancedb/issues), or bring questions and ideas to [Discord](https://discord.gg/zMM32dvNtd).

<a href="https://github.com/lancedb/lancedb/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=lancedb/lancedb" />
</a>

## License

See [LICENSE](./LICENSE) for the project license.

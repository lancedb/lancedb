<div align="center">

<a href="https://lancedb.com"><img src="docs/src/assets/readme/banner.svg" alt="LanceDB: the multimodal lakehouse for AI, where teams store, generate features, search, and curate the data that trains their models." width="100%"></a>

[![PyPI](https://img.shields.io/pypi/v/lancedb?label=pypi&color=ff5c2b)](https://pypi.org/project/lancedb/)
[![npm](https://img.shields.io/npm/v/@lancedb/lancedb?label=npm&color=ff5c2b)](https://www.npmjs.com/package/@lancedb/lancedb)
[![crates.io](https://img.shields.io/crates/v/lancedb?label=crates.io&color=ff5c2b)](https://crates.io/crates/lancedb)
[![Docs](https://img.shields.io/badge/docs-docs.lancedb.com-ff5c2b)](https://docs.lancedb.com)

[![Website](https://img.shields.io/badge/-Website-100000?style=for-the-badge&labelColor=ff5c2b&color=ff5c2b)](https://lancedb.com/)
[![Blog](https://img.shields.io/badge/Blog-100000?style=for-the-badge&labelColor=ff5c2b&color=ff5c2b)](https://blog.lancedb.com/)
[![Discord](https://img.shields.io/badge/-Discord-100000?style=for-the-badge&logo=discord&logoColor=white&labelColor=ff5c2b&color=ff5c2b)](https://discord.gg/zMM32dvNtd)
[![Twitter](https://img.shields.io/badge/-Twitter-100000?style=for-the-badge&logo=x&logoColor=white&labelColor=ff5c2b&color=ff5c2b)](https://twitter.com/lancedb)
[![LinkedIn](https://img.shields.io/badge/-LinkedIn-100000?style=for-the-badge&logo=linkedin&logoColor=white&labelColor=ff5c2b&color=ff5c2b)](https://www.linkedin.com/company/lancedb/)

</div>

LanceDB is the multimodal lakehouse for AI, where teams store, generate features, search, and curate the data that trains their models. Built on the open [Lance format](https://lance.org).

Store images, video, audio, text and embeddings next to their metadata, in versioned tables. Add feature columns without rewriting the data, run vector, full-text and hybrid search with SQL filters, and stream shuffled batches into PyTorch, all on the same table.

The core is written in Rust, with SDKs for Python, TypeScript and Rust. [LanceDB Embedded](https://docs.lancedb.com/basics/lancedb-embedded) is open source and runs inside your application, like SQLite, with your data on local disk or in object storage. LanceDB Enterprise adds distributed indexing, search and jobs, SQL, computed columns and near-duplicate detection at production scale. See [Embedded vs Enterprise](https://docs.lancedb.com/basics/embedded-vs-enterprise).

For questions, join us on [Discord](https://discord.gg/zMM32dvNtd). For bugs and feature requests, open a [GitHub issue](https://github.com/lancedb/lancedb/issues). LanceDB is open source under the [Apache 2.0](./LICENSE) license.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/src/assets/readme/pipeline-dark.svg">
  <img alt="Your data (images, video, audio, text, embeddings) flows through four stages: Transform, Search, Curate and Train. All four run on one LanceDB table, stored in the open Lance format on local disk or object storage." src="docs/src/assets/readme/pipeline-light.svg" width="100%">
</picture>

## Quickstart

```shell
pip install lancedb pandas torch
```

One table, the whole pipeline:

```python
import lancedb
import torch
from lancedb.streaming import StreamingDataset

# A few images: a caption, the image size and an embedding for each
data = [
    {"caption": "cat on a sofa",        "width": 1024, "height": 768,  "vector": [0.9, 0.1, 0.0, 0.2]},
    {"caption": "cat in a window",      "width": 800,  "height": 600,  "vector": [0.8, 0.2, 0.1, 0.1]},
    {"caption": "dog at the beach",     "width": 1280, "height": 720,  "vector": [0.1, 0.9, 0.2, 0.0]},
    {"caption": "portrait of a dog",    "width": 600,  "height": 900,  "vector": [0.2, 0.8, 0.1, 0.1]},
    {"caption": None,                   "width": 1024, "height": 768,  "vector": [0.5, 0.5, 0.5, 0.5]},
    {"caption": "city street at night", "width": 1920, "height": 1080, "vector": [0.0, 0.1, 0.9, 0.8]},
]

db = lancedb.connect("./lancedb-quickstart")    # or s3://bucket/path
tbl = db.create_table("images", data)

# Transform: add a feature column without rewriting the table
tbl.add_columns({"aspect_ratio": "CAST(width AS FLOAT) / height"})

# Search: find images like the cat on a sofa, landscape only (using the new feature)
query_embedding = data[0]["vector"]
hits = tbl.search(query_embedding).where("aspect_ratio >= 1").limit(2).to_pandas()

# Curate: drop portrait images and rows with no caption
tbl.delete("aspect_ratio < 1 OR caption IS NULL")

# Train: pin this version, then stream shuffled batches into PyTorch
tbl.tags.create("train-v1", tbl.version)
loader = torch.utils.data.DataLoader(StreamingDataset(tbl, shuffle_seed=42), batch_size=64)
```

## What you can do

| Stage | What you can do | Docs |
|---|---|---|
| **Transform** | Add feature columns without rewriting the table, even when it holds images, video and embeddings. Backfill and incremental refresh run on LanceDB Enterprise. | [Feature engineering →](https://docs.lancedb.com/feature-engineering) |
| **Search** | Vector, full-text and hybrid search with SQL filters, over billions of rows. | [Search →](https://docs.lancedb.com/search/vector-search) |
| **Curate** | Filter, sample, merge and delete rows. Tag and time-travel versions, so every experiment is reproducible. | [Curation →](https://docs.lancedb.com/curation) |
| **Train** | Stream shuffled, split batches straight into PyTorch with `StreamingDataset` and `Permutation`. | [Training →](https://docs.lancedb.com/training/data-loading) |

## Already have a Lance dataset?

Every Lance dataset is already a LanceDB table:

```python
db = lancedb.connect("/data")
tbl = db.open_table("frames")   # opens /data/frames.lance
```

## LanceDB and Lance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/src/assets/readme/lance-vs-lancedb-dark.svg">
  <img alt="lancedb is the multimodal lakehouse: use it for the pipeline. pylance is the Lance format's own low-level library. Both read and write the same Lance files: /data/clips.lance is lancedb.connect('/data').open_table('clips')." src="docs/src/assets/readme/lance-vs-lancedb-light.svg" width="100%">
</picture>

[Lance](https://lance.org) is the open, columnar file format. `lancedb` is the multimodal lakehouse built on it: use it to generate features, search, curate and train on your data. `pylance` (`import lance`) is the format's own low-level library. Both read and write the same files.

## Integrations

PyTorch · Pandas · Polars · DuckDB · Apache Arrow · [LeRobot](https://docs.lancedb.com/integrations/lerobotdataset) · [FiftyOne](https://docs.lancedb.com/integrations/data/voxel51) · dlt · [LangChain](https://docs.lancedb.com/integrations/ai/langchain) · [LlamaIndex](https://docs.lancedb.com/integrations/ai/llamaIndex) and more in the [integrations docs](https://docs.lancedb.com/integrations).

## SDKs

| Language | Install | Reference |
|---|---|---|
| Python | `pip install lancedb` | [Python SDK](https://lancedb.github.io/lancedb/python/python/) |
| TypeScript | `npm i @lancedb/lancedb` | [TypeScript SDK](https://lancedb.github.io/lancedb/js/globals/) |
| Rust | `cargo add lancedb` | [docs.rs](https://docs.rs/lancedb/latest/lancedb/) |
| REST | n/a | [REST API](https://docs.lancedb.com/api-reference/rest) |

## **Star LanceDB to get updates!**

<details>
<summary>⭐ Click here ⭐  to see how fast we're growing!</summary>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/svg?repos=lancedb/lancedb&theme=dark&type=Date">
  <img width="100%" src="https://api.star-history.com/svg?repos=lancedb/lancedb&theme=dark&type=Date">
</picture>
</details>

## **Join Us and Contribute**

We welcome contributions from everyone! Whether you're a developer, researcher, or just someone who wants to help out. 

If you have any suggestions or feature requests, please feel free to open an issue on GitHub or discuss it on our [**Discord**](https://discord.gg/G5DcmnZWKB) server.

[**Check out the GitHub Issues**](https://github.com/lancedb/lancedb/issues) if you would like to work on the features that are planned for the future. If you have any suggestions or feature requests, please feel free to open an issue on GitHub. 

## **Contributors**

<a href="https://github.com/lancedb/lancedb/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=lancedb/lancedb" />
</a>


## **Stay in Touch With Us**
<div align="center">

</br>

[![Website](https://img.shields.io/badge/-Website-100000?style=for-the-badge&labelColor=ff5c2b&color=ff5c2b)](https://lancedb.com/)
[![Blog](https://img.shields.io/badge/Blog-100000?style=for-the-badge&labelColor=ff5c2b&color=ff5c2b)](https://blog.lancedb.com/)
[![Discord](https://img.shields.io/badge/-Discord-100000?style=for-the-badge&logo=discord&logoColor=white&labelColor=ff5c2b&color=ff5c2b)](https://discord.gg/zMM32dvNtd)
[![Twitter](https://img.shields.io/badge/-Twitter-100000?style=for-the-badge&logo=x&logoColor=white&labelColor=ff5c2b&color=ff5c2b)](https://twitter.com/lancedb)
[![LinkedIn](https://img.shields.io/badge/-LinkedIn-100000?style=for-the-badge&logo=linkedin&logoColor=white&labelColor=ff5c2b&color=ff5c2b)](https://www.linkedin.com/company/lancedb/)

</div>


## License

See [LICENSE](./LICENSE) for the project license.

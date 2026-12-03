# LanceDB Rust SDK

<a href="https://crates.io/crates/lancedb">![img](https://img.shields.io/crates/v/lancedb)</a>
<a href="https://docs.rs/lancedb/latest/lancedb/">![Docs.rs](https://img.shields.io/docsrs/lancedb)</a>

LanceDB is the data platform for multimodal AI. Curate, transform, train on and search
your data, all in one table. It is built on the open [Lance format](https://lance.org) and
runs from a laptop to petabytes.

- **Curate**: filter, sample, merge and delete rows; tag and time-travel versions.
- **Transform**: add and backfill feature columns without rewriting the table.
- **Train**: stream shuffled, split batches into your training loop.
- **Search**: vector, full-text and hybrid search with SQL filters.

Already have a Lance dataset? LanceDB Embedded opens it in place, with no conversion:
`/data/frames.lance` opens with `connect("/data")` and `open_table("frames")`.

Docs: https://docs.lancedb.com

> [!TIP]
> A transitive dependency of `lancedb` is `lzma-sys`, which uses dynamic linking
> by default. If you want to statically link `lzma-sys`, you should activate it's
> `static` feature by adding the following to your dependencies:
>
> ```toml
> lzma-sys = { version = "*", features = ["static"] }
> ```

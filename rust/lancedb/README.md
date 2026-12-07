# LanceDB Rust SDK

<a href="https://crates.io/crates/lancedb">![img](https://img.shields.io/crates/v/lancedb)</a>
<a href="https://docs.rs/lancedb/latest/lancedb/">![Docs.rs](https://img.shields.io/docsrs/lancedb)</a>

LanceDB is the multimodal lakehouse for AI, where teams store, generate features, search, and curate the data that trains their models. Built on the open [Lance format](https://lance.org).

- **Transform**: add feature columns without rewriting the table.
- **Search**: vector, full-text and hybrid search with SQL filters.
- **Curate**: filter, sample, merge and delete rows; tag and time-travel versions.
- **Train**: stream shuffled, split batches into your training loop.

Every Lance dataset is already a LanceDB table:

```rust
let db = lancedb::connect("/data").execute().await?;
let tbl = db.open_table("frames").execute().await?; // opens /data/frames.lance
```

Docs: https://docs.lancedb.com

> [!TIP]
> A transitive dependency of `lancedb` is `lzma-sys`, which uses dynamic linking
> by default. If you want to statically link `lzma-sys`, you should activate it's
> `static` feature by adding the following to your dependencies:
>
> ```toml
> lzma-sys = { version = "*", features = ["static"] }
> ```

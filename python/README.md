# LanceDB Python SDK

LanceDB is the multimodal lakehouse for AI, where teams store, generate features, search, and curate the data that trains their models. Built on the open [Lance format](https://lance.org).

- **Transform**: add feature columns without rewriting the table.
- **Search**: vector, full-text and hybrid search with SQL filters.
- **Curate**: filter, sample, merge and delete rows; tag and time-travel versions.
- **Train**: stream shuffled, split batches into your training loop.

Every Lance dataset is already a LanceDB table:

```python
db = lancedb.connect("/data")
tbl = db.open_table("frames")  # opens /data/frames.lance
```

Docs: https://docs.lancedb.com

## Installation

```bash
pip install lancedb
```

If no wheel is published for your platform, pip builds `lancedb` from the source distribution. That build needs a [Rust toolchain](https://rustup.rs/) and [protoc](https://grpc.io/docs/protoc-installation/) (the Protocol Buffers compiler) on your `PATH`, and can take a while.

### Pre-Haswell x86_64 hosts: `lancedb-compat`

The default `lancedb` wheel targets `x86-64-haswell` (AVX2 + FMA + F16C) for full performance on modern hardware. Pre-Haswell hosts — Intel Sandy Bridge / Ivy Bridge / Westmere; AMD Bulldozer / Piledriver / Steamroller — don't have AVX2 and crash with `Illegal instruction` at `import lancedb`.

For those hosts, install the `lancedb-compat` package instead:

```bash
pip install lancedb-compat
```

Same Python API (`import lancedb` works as usual). The compat wheel is compiled at the `x86-64-v2` baseline (Nehalem-class) and uses runtime SIMD dispatch in the embedded lance crate to pick the right kernel tier (scalar / AVX / AVX+FMA / AVX2+FMA / AVX-512) at load time, so it still goes fast on modern hardware while running cleanly on the pre-Haswell silicon (if `pylance` is installed, `lance.simd_info()` reports which tier was selected).

`lancedb` and `lancedb-compat` install to the same `lancedb/` namespace and conflict at install time. Pick one. To switch, `pip uninstall lancedb` first, then `pip install lancedb-compat` (or vice-versa).

If you need a custom baseline (or `lancedb-compat` isn't yet published for your platform), build from source with the override:

```bash
RUSTFLAGS="-C target-cpu=x86-64-v2" maturin build --release
pip install ./target/wheels/lancedb-*.whl
```

### Preview Releases

Stable releases are created about every 2 weeks. For the latest features and bug fixes, you can install the preview release. These releases receive the same level of testing as stable releases, but are not guaranteed to be available for more than 6 months after they are released. Once your application is stable, we recommend switching to stable releases.


```bash
pip install --pre --extra-index-url https://pypi.fury.io/lancedb/ lancedb
```

Most applications only need `lancedb`. Install the optional `pylance` extra and
include the Lance preview index only when building query engines or connectors,
calling format-level `lance` APIs directly, or converting plain-scan lazy or
legacy blob columns with `to_pandas()`:

```bash
pip install --pre \
  --extra-index-url https://pypi.fury.io/lancedb/ \
  --extra-index-url https://pypi.fury.io/lance-format/ \
  "lancedb[pylance]"
```

With uv, also select the best matching version across the indexes:

```bash
uv pip install --prerelease allow \
  --index https://pypi.fury.io/lancedb/ \
  --index https://pypi.fury.io/lance-format/ \
  --index-strategy unsafe-best-match \
  "lancedb[pylance]"
```

The LanceDB preview index contains old `pylance` releases; current Lance previews
are published to the `lance-format` index. By default, uv only considers versions
from the first index containing a package, which can select an old `pylance` or
backtrack to an older LanceDB release. `unsafe-best-match` searches all configured
indexes, like pip; use it only with indexes you trust. Install the extra rather
than an unconstrained `pylance` so LanceDB's minimum supported version is enforced.

### Threading in CPU-limited containers

LanceDB uses separate pools for compute work and storage I/O. On a container with
two visible CPUs, current releases intentionally use one compute worker by default;
no manual configuration is needed. If every query logs an I/O core reservation
warning on a two-CPU container, upgrade from LanceDB 0.21.1 or earlier.

The two commonly tuned environment variables control different resources:

- `LANCE_CPU_THREADS` overrides the number of compute workers. One worker is the
  appropriate setting for a two-CPU container when an explicit override is needed.
- `LANCE_IO_THREADS` controls concurrent storage operations, not reserved CPU
  cores. Its default can be greater than the number of CPUs because I/O workers
  spend much of their time waiting for storage.

Keep the defaults unless measurements show that the workload benefits from an
override. See the [Lance threading model](https://lance.org/guide/performance/#threading-model)
for the current defaults and tuning guidance.

## Usage

### Basic Example

```python
import lancedb

db = lancedb.connect("<PATH_TO_LANCEDB_DATASET>")
table = db.open_table("my_table")
results = table.search([0.1, 0.3]).limit(20).to_list()
print(results)
```

### From search to training

This example uses pandas for `to_pandas()` and PyTorch for `StreamingDataset`.
Install both with `pip install pandas torch`.

One table through feature engineering, search, curation and training. It writes only
to its own `./lancedb-quickstart` folder, so it never touches your tables:

```python
import lancedb
import torch
from lancedb.streaming import StreamingDataset

# A few images: a caption, the image size and an embedding for each
data = [
    {
        "caption": "cat on a sofa",
        "width": 1024,
        "height": 768,
        "vector": [0.9, 0.1, 0.0, 0.2],
    },
    {
        "caption": "cat in a window",
        "width": 800,
        "height": 600,
        "vector": [0.8, 0.2, 0.1, 0.1],
    },
    {
        "caption": "dog at the beach",
        "width": 1280,
        "height": 720,
        "vector": [0.1, 0.9, 0.2, 0.0],
    },
    {
        "caption": "portrait of a dog",
        "width": 600,
        "height": 900,
        "vector": [0.2, 0.8, 0.1, 0.1],
    },
    {"caption": None, "width": 1024, "height": 768, "vector": [0.5, 0.5, 0.5, 0.5]},
    {
        "caption": "city street at night",
        "width": 1920,
        "height": 1080,
        "vector": [0.0, 0.1, 0.9, 0.8],
    },
]

db = lancedb.connect("./lancedb-quickstart")  # or s3://bucket/path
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
loader = torch.utils.data.DataLoader(
    StreamingDataset(tbl, shuffle_seed=42), batch_size=64
)
```

### Opening an existing Lance dataset

`db.open_table("frames")` opens `<db folder>/frames.lance`. If a Lance dataset's folder
doesn't end in `.lance`, open it by path:

```python
db.open_table("frames", location="s3://bucket/datasets/frames")
```

### Development

See [CONTRIBUTING.md](./CONTRIBUTING.md) for information on how to contribute to LanceDB.

### Opening SQL blob descriptors

A SQL `blob_descriptor(video)` result keeps the Blob V2 storage metadata and a
`source` struct containing its table URI, version, commit timestamp, branch,
column and row identity. This example uses a remote SQL connection whose SQL
service produces those source-bearing descriptors. Open the reference on the
source table to read incrementally:

```python
rows = db.execute_query("""
    SELECT f.timestamp, blob_descriptor(v.video) AS video
    FROM videos v JOIN frames f ON v.id = f.video_id
""").read_all()

videos = db.open_table("videos")
for row in rows.to_pylist():
    if row["video"] is not None:
        with videos.open_blob_file(row["video"]) as video:
            frame = extract_frame(video, row["timestamp"])
```

`open_blob_file` accepts the dictionary or an Arrow struct scalar directly. It
keeps the query's version and branch without changing the table handle's checkout.
Payload bytes load on reads. An external blob with an unspecified size may need a
metadata-only HEAD request to open.

`videos.open_blob_files(rows["video"])` returns an iterator over the same handles,
preserving order, duplicates and nulls (`None`). It accepts Arrow arrays/chunked
arrays or another iterable and opens each handle as iteration advances. Close each
non-null handle after use. Async tables offer `await videos.open_blob_file(...)`
and `async for video in videos.open_blob_files(...)`.

```python
for video in videos.open_blob_files(rows["video"]):
    if video is not None:
        with video:
            header = video.read(4096)
```

To extract a frame while retaining each row's timestamp, iterate over the
handles and rows together:

```python
for row, video in zip(rows.to_pylist(), videos.open_blob_files(rows["video"])):
    if video is not None:
        with video:
            frame = extract_frame(video, row["timestamp"])
```

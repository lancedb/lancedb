# LanceDB CLI

The `lancedb-cli` crate builds the `lancedb` executable. It opens a SQL
shell, executes SQL files, and manages authentication and connection profiles.

Building from source requires Rust, a C/C++ toolchain, CMake, and the Protocol
Buffers compiler (`protoc`). On macOS, install the Xcode Command Line Tools.
From this repository, run:

```sh
cargo install --locked --path rust/lancedb/cli
lancedb --version
lancedb profile list
```

See the [CLI guide](https://github.com/lancedb/lancedb/blob/main/docs/web/tools/cli.mdx)
for connection and SQL examples.

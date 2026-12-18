# LanceDB CLI

Install with `pipx install lancedb-tools` or run `uvx --from lancedb-tools lancedb --help`.
When a compatible wheel is unavailable, the Python installer builds the native
`lancedb` executable with Cargo. Install Rust through rustup, a C/C++ toolchain,
CMake and `protoc` before building. On Intel macOS, use the Xcode Command Line Tools.
Cargo downloads the dependencies pinned in the release's `Cargo.lock`.

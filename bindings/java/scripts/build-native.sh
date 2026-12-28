#!/usr/bin/env bash
# Build the LanceDB Rust staticlib, C ABI shim, and JNI shared library.
set -euo pipefail

JAVA_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT="$(cd "$JAVA_DIR/../.." && pwd)"
FEATURES="remote,metrics-otel,experimental-functions"

export PATH="$HOME/.cargo/bin:$PATH"
export RUSTUP_TOOLCHAIN="${RUSTUP_TOOLCHAIN:-stable}"

echo "[1/4] cargo build --release -p lancedb --features $FEATURES"
cd "$ROOT"
cargo build --release --offline -p lancedb --features "$FEATURES"

echo "[2/4] linking liblancedb_jni.so"
JAVA_INC="${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")}/include"
mkdir -p "$JAVA_DIR/native/lib"
g++ -O2 -fPIC -shared -std=c++17 \
    -I"$JAVA_INC" -I"$JAVA_INC/linux" \
    -I"$JAVA_DIR/native/include" \
    "$JAVA_DIR/gen/cpp/lancedb_jni.cpp" \
    "$JAVA_DIR/gen/cpp/lancedb_py_jni.cpp" \
    -Wl,--whole-archive "$ROOT/target/release/liblancedb.a" -Wl,--no-whole-archive \
    -lpthread -ldl -lm -lz \
    -o "$JAVA_DIR/native/lib/liblancedb_jni.so"

echo "[3/4] copying native library into Maven resources"
mkdir -p "$JAVA_DIR/lancedb-native/src/main/resources/org/bytedeco/lancedb/linux-x86_64"
cp "$JAVA_DIR/native/lib/liblancedb_jni.so" \
   "$JAVA_DIR/lancedb-native/src/main/resources/org/bytedeco/lancedb/linux-x86_64/liblancedb_jni.so"

echo "[4/4] mvn clean install"
cd "$JAVA_DIR"
mvn -DskipTests clean install
echo "Done: $JAVA_DIR/native/lib/liblancedb_jni.so"

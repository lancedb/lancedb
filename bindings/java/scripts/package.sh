#!/usr/bin/env bash
# Package LanceDB Java artifacts (the native library, Java glue, generated wrappers, examples).
set -euo pipefail

JAVA_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIST_DIR="${1:-$JAVA_DIR/dist}"
VERSION="$(sed -n 's/.*<lancedb.version>\(.*\)<\/lancedb.version>.*/\1/p' "$JAVA_DIR/pom.xml")"

cd "$JAVA_DIR"
mvn -DskipTests clean install

rm -rf "$DIST_DIR"
mkdir -p "$DIST_DIR"

cp lancedb-native/target/lancedb-native-"$VERSION".jar "$DIST_DIR/"
cp lancedb-native/target/lancedb-native-"$VERSION"-linux-x86_64.jar "$DIST_DIR/"
cp lancedb/target/lancedb-"$VERSION".jar "$DIST_DIR/"
cp examples/target/lancedb-examples-"$VERSION".jar "$DIST_DIR/"
cp native/lib/liblancedb_jni.so "$DIST_DIR/"

# Provide the exact packaged directory structure for consumers that vendor the repo directly.
mkdir -p "$DIST_DIR/repo/org/bytedeco/lancedb/linux-x86_64"
cp native/lib/liblancedb_jni.so "$DIST_DIR/repo/org/bytedeco/lancedb/linux-x86_64/"
cp -r lancedb/src/main/java/org/bytedeco/lancedb "$DIST_DIR/repo/org/bytedeco/"

echo "Packaged version $VERSION into $DIST_DIR"
ls -lh "$DIST_DIR"

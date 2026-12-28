# LanceDB Java Bindings (nativebridge full Rust transpilation)

`bindings/java` contains a full Rust-to-Java transpilation of `rust/lancedb` generated with
the `nativebridge` / `JavaBeatRust` toolchain, plus a Python-API-compatible high-level Java
facade and the native JNI shared library.

Version: `0.43.0-beta.16` (matching `rust/lancedb/Cargo.toml`).

## Layout

```
bindings/java/
├── abi.json                   # Full API IR emitted by rust-api-scanner
├── gen/
│   ├── cpp/lancedb_jni.cpp    # Generated C++ JNI glue (standard ABI)
│   ├── cpp/lancedb_py_jni.cpp # Python-API replica JNI glue
│   ├── java/                  # Generated Java sources (capitalized interfaces)
│   └── scala/LancedbFacade.scala
├── native/
│   ├── include/lancedb.h      # Generated C ABI header
│   ├── include/lancedb_py.h   # Python-API replica C ABI header
│   ├── shim/src/lib.rs        # Rust C ABI bridge
│   ├── shim/src/py_api.rs     # Rust Python-API replica bridge
│   └── lib/liblancedb_jni.so  # Linked native library (linux-x86_64)
├── lancedb-parent (pom.xml)   # Maven parent POM
├── lancedb-native/            # Platform classifier JAR with liblancedb_jni.so
├── lancedb/                   # Java glue + generated wrappers + Python replica API
├── examples/                  # PythonApiParityExample, StressBenchmark
├── doc/USAGE.md
└── scripts/build-native.sh, scripts/package.sh
```

Only the Rust crate `rust/lancedb` is transpiled. Node.js, Python, and other language
bindings are untouched.

## Build

Prerequisites: Rust stable, JDK 17+, Maven 3.8+, g++ (C++17).

```bash
cd bindings/java
bash scripts/build-native.sh    # cargo build --release, link JNI .so, mvn clean install
bash scripts/package.sh         # emit distributable JARs and directory layout in dist/
```

`build-native.sh` builds `rust/lancedb` with features `remote,metrics-otel,experimental-functions`
as a `staticlib` (`target/release/liblancedb.a`), links the generated C++ JNI glue with
`-Wl,--whole-archive` into `liblancedb_jni.so`, and installs it into
`lancedb-native/src/main/resources/org/bytedeco/lancedb/linux-x86_64/`.

## Quickstart (Python API replica)

Maven dependency:

```xml
<dependency>
  <groupId>org.bytedeco</groupId>
  <artifactId>lancedb</artifactId>
  <version>0.43.0-beta.16</version>
</dependency>
```

`NativeLoader` loads `liblancedb_jni.so` from the classpath (or `java.library.path`) automatically.

```java
import org.bytedeco.lancedb.*;
import java.util.*;

try (Connection db = LanceDB.connect("/tmp/lancedb-java")) {
    List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", i);
        row.put("category", i % 2 == 0 ? "even" : "odd");
        row.put("vector", new float[]{i * 0.01f, (100 - i) * 0.01f, 0.5f});
        rows.add(row);
    }
    try (Table table = db.createTable("items", rows)) {
        System.out.println(table.countRows());          // 100
        System.out.println(db.tableNames());            // [items]
        try (Query q = table.search(new float[]{0.0f, 1.0f, 0.5f})
                .where("id > 10").limit(5).select("id", "category")) {
            for (Map<String, Object> r : q.toRows()) System.out.println(r);
        }
    }
}
```

Python equivalent:

```python
import lancedb
db = lancedb.connect("/tmp/lancedb-java")
table = db.create_table("items", rows)
table.search([0.0, 1.0, 0.5]).where("id > 10").limit(5).select("id", "category").to_arrow()
```

### Supported Python-style operations

| Python | Java |
|---|---|
| `lancedb.connect(uri)` | `LanceDB.connect(uri)` |
| `db.table_names()` | `db.tableNames()` |
| `db.create_table(name, rows)` | `db.createTable(name, rows)` |
| `db.open_table(name)` | `db.openTable(name)` |
| `table.name` | `table.name()` |
| `table.count_rows()` | `table.countRows()` |
| `table.schema` | `table.schemaJson()` |
| `table.to_arrow()` | `table.toArrowJson()` / `table.toRows()` |
| `table.add(rows)` | `table.add(rows)` |
| `table.delete(predicate)` | `table.delete(predicate)` |
| `table.search(vector)` | `table.search(float[])` |
| `q.where(pred).limit(n).select(cols)` | `q.where(pred).limit(n).select(cols...)` |
| `q.to_arrow()` | `q.toArrowJson()` / `q.toRows()` |

All handle-owning types (`Connection`, `Table`, `Query`, and generated wrappers) implement
`AutoCloseable`.

## Full generated Rust API

The scanner emitted 430 API types (385 opaque + 45 traits), 1,622 C ABI functions, and 408
compiled Java classes under `org.bytedeco.lancedb.generated`. Rust traits become PascalCase
Java interfaces; concrete wrappers declare `implements AutoCloseable, <Trait>, ...` to preserve
the trait/inheritance relationships, and Rust module hierarchy is reflected in the generated
type names and package layout.

## Examples & benchmarks

```bash
cd bindings/java
java -cp "examples/target/classes:lancedb/target/classes" \
     org.bytedeco.lancedb.examples.PythonApiParityExample
java -cp "examples/target/classes:lancedb/target/classes" \
     org.bytedeco.lancedb.examples.StressBenchmark
```

`PythonApiParityExample` mirrors the LanceDB Python quickstart (connect, create_table,
count_rows, table_names, schema, vector search with `.where().limit().select()`, `to_arrow`).
`StressBenchmark` ingests 10,000 rows and runs 800 vector queries with latency percentiles.

Reference measurement (this machine, Linux x86_64, GraalVM 25, 10k rows, 800 queries):

```
connect=316 ms
create_table rows=10000 time=189 ms throughput=52910.1 rows/s
queries=800 errors=0 time=1223 ms throughput=654.1 qps p50=5488 us p99=22106 us
```

The JNI boundary calls straight into the compiled Rust `lancedb` engine (Tokio current-thread
runtime per call, Arrow record batches built directly from row data), avoiding Python GIL
contention and per-row FFI overhead.

## safetensors version note

The official Hugging Face `safetensors` release used for the prior Rust transpilation was
`0.5.0`; the `safetensors-fork` variant carried `0.9.0-dev.0`. This project's version is
derived from `rust/lancedb/Cargo.toml` (`0.43.0-beta.16`) and does not depend on
`safetensors` at build time.

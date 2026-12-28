# Issue Proposal: First-class Java bindings generated from the Rust core

> Draft for `lancedb/lancedb`. Suggested title:
> `Java bindings: full Rust API transpilation via nativebridge (Python API parity + JNI benchmark)`

## Problem

LanceDB's Rust core (`rust/lancedb`) powers the Python and Node.js clients, but JVM
applications have no first-class, complete Java client. Maintaining a hand-written Java
bridge duplicates the Rust API surface, drifts from upstream changes, and typically goes
through Python or JSON subprocesses that add GIL contention and serialization overhead.

## Proposal

Add `bindings/java` generated mechanically from the Rust crate using `nativebridge`
(`rust-api-scanner` + `BindingGenerator`):

- Complete API coverage: 430 Rust API types, 1,622 C ABI functions, 408 generated Java
  classes/interfaces with PascalCase names, `implements` trait relationships, and preserved
  module hierarchy.
- Python-API-compatible facade (`LanceDB.connect`, `Connection.createTable`,
  `Table.search().where().limit().select().toRows()`) so Python examples translate 1:1.
- Direct JNI -> Rust engine calls on a Tokio current-thread runtime, with Arrow batches
  built directly in native code.
- Standard Maven multi-module packaging (`org.bytedeco:lancedb:0.43.0-beta.16`,
  `lancedb-native` platform classifier JAR).

## Benchmarks (10,000 rows, 800 vector queries, Linux x86_64 / GraalVM 25)

```
connect=258 ms
create_table rows=10000 time=196 ms throughput=51020.4 rows/s
queries=800 errors=0 time=1102 ms throughput=726.0 qps p50=5545 us p99=25834 us
```

These numbers come from `bindings/java/examples/src/main/java/org/bytedeco/lancedb/examples/StressBenchmark.java`
and are reproducible with `bash scripts/build-native.sh && bash scripts/package.sh`.

## Example

```java
try (Connection db = LanceDB.connect("/tmp/lancedb-java")) {
    List<Map<String, Object>> rows = ...; // id, category, vector: float[]
    try (Table table = db.createTable("items", rows)) {
        System.out.println(table.countRows());
        try (Query q = table.search(new float[]{0.0f, 1.0f, 0.5f})
                .where("id > 10").limit(5).select("id", "category")) {
            q.toRows().forEach(System.out::println);
        }
    }
}
```

Python equivalent:

```python
db = lancedb.connect("/tmp/lancedb-java")
table = db.create_table("items", rows)
table.search([0.0, 1.0, 0.5]).where("id > 10").limit(5).select("id", "category").to_arrow()
```

## Benefits for upstream

1. Zero duplication of the Rust API surface: regeneration from `rust/lancedb` keeps Java in
   sync with Rust changes.
2. JVM ecosystem access (Spark/Flink/Trino/Spring) without Python runtime or GIL.
3. Same Arrow/Lance/DataFusion engine and query results as the Python client.
4. Reproducible build scripts and parity + stress test suites in CI.

See `bindings/java/doc/UPSTREAM_PR.md` for the corresponding PR proposal and
`bindings/java/doc/USAGE.md` for full build/usage documentation.

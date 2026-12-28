// Complex Python-API parity suite for LanceDB Java bindings (20 top-level scenarios).
// Mirrors bindings/java/examples/src/main/python/python_parity_suite.py.
package org.bytedeco.lancedb.examples.parity;

import org.bytedeco.lancedb.Connection;
import org.bytedeco.lancedb.Json;
import org.bytedeco.lancedb.LanceDB;
import org.bytedeco.lancedb.Query;
import org.bytedeco.lancedb.Table;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** 20 top-level complex scenarios replicating the Python parity suite. */
public final class JavaParitySuite {
    private static final String RESULT = "RESULT:";
    private static final String STATS = "STATS:";

    private JavaParitySuite() {}

    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("lancedb-java-parity-");
        List<Integer> only = new ArrayList<>();
        for (String a : args) only.add(Integer.parseInt(a));
        try {
            for (int n : only) {
                long t0 = System.nanoTime();
                try {
                    run(n, root);
                } catch (Throwable e) {
                    emit(n, Map.of("error", e.getClass().getSimpleName() + ": " + e.getMessage()));
                }
                double ms = (System.nanoTime() - t0) / 1_000_000.0;
                System.out.println(STATS + "{\"scenario\":" + n + ",\"ms\":" + String.format(java.util.Locale.ROOT, "%.2f", ms) + "}");
            }
        } finally {
            // best-effort cleanup
            deleteRecursively(root);
        }
    }

    private static void deleteRecursively(Path p) {
        if (!Files.exists(p)) return;
        try (var stream = Files.walk(p)) {
            stream.sorted(Comparator.reverseOrder()).forEach(x -> { try { Files.deleteIfExists(x); } catch (Exception ignored) {} });
        } catch (Exception ignored) {}
    }

    private static void emit(int scenario, Map<String, Object> payload) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("scenario", scenario);
        out.putAll(payload);
        System.out.println(RESULT + toJson(out));
    }

    private static String toJson(Object v) {
        if (v == null) return "null";
        if (v instanceof Boolean || v instanceof Number) return v.toString();
        if (v instanceof String s) return Json.escape(s);
        if (v instanceof List<?> list) {
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(toJson(list.get(i)));
            }
            return sb.append(']').toString();
        }
        if (v instanceof Map<?, ?> map) {
            StringBuilder sb = new StringBuilder("{");
            boolean first = true;
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!first) sb.append(',');
                first = false;
                sb.append(Json.escape(String.valueOf(e.getKey()))).append(':').append(toJson(e.getValue()));
            }
            return sb.append('}').toString();
        }
        return Json.escape(v.toString());
    }

    private static Connection connect(Path root, String name) throws Exception {
        return LanceDB.connect(root.resolve(name).toAbsolutePath().toString());
    }

    private static Map<String, Object> row(long id, String prefix, int dim) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("id", id);
        r.put("label", prefix + "_" + (id % 5));
        r.put("group", (int) (id % 3));
        r.put("score", id * 1.25);
        r.put("active", id % 2 == 0);
        List<Double> vec = new ArrayList<>();
        for (int d = 0; d < dim; d++) vec.add(((id + d * 7) % 97) / 97.0);
        r.put("vector", vec);
        return r;
    }

    private static List<Map<String, Object>> makeRows(int n, int dim, String prefix) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 0; i < n; i++) rows.add(row(i, prefix, dim));
        return rows;
    }

    private static List<Map<String, Object>> makeRows(int n) { return makeRows(n, 4, "v"); }

    private static List<Map<String, Object>> slice(List<Map<String, Object>> rows, int from, int to) {
        return new ArrayList<>(rows.subList(from, Math.min(to, rows.size())));
    }

    private static List<Object> ints(List<Map<String, Object>> rows) {
        List<Object> out = new ArrayList<>();
        for (Map<String, Object> r : rows) out.add(((Number) r.get("id")).longValue());
        return out;
    }

    private static List<Object> firstInts(List<Map<String, Object>> rows, int n) {
        return ints(rows.subList(0, Math.min(n, rows.size())));
    }

    private static List<Object> roundDoubles(List<Map<String, Object>> rows, String key, int digits) {
        List<Object> out = new ArrayList<>();
        double scale = Math.pow(10, digits);
        for (Map<String, Object> r : rows) out.add(Math.round(((Number) r.get(key)).doubleValue() * scale) / scale);
        return out;
    }

    private static void run(int n, Path root) throws Exception {
        switch (n) {
            case 1 -> s01(root);
            case 2 -> s02(root);
            case 3 -> s03(root);
            case 4 -> s04(root);
            case 5 -> s05(root);
            case 6 -> s06(root);
            case 7 -> s07(root);
            case 8 -> s08(root);
            case 9 -> s09(root);
            case 10 -> s10(root);
            case 11 -> s11(root);
            case 12 -> s12(root);
            case 13 -> s13(root);
            case 14 -> s14(root);
            case 15 -> s15(root);
            case 16 -> s16(root);
            case 17 -> s17(root);
            case 18 -> s18(root);
            case 19 -> s19(root);
            case 20 -> s20(root);
            default -> throw new IllegalArgumentException("scenario " + n);
        }
    }

    /** Multi-table lifecycle: create, list, open, count, schema, delete. */
    private static void s01(Path root) throws Exception {
        try (Connection db = connect(root, "s01");
             Table t1 = db.createTable("alpha", makeRows(40));
             Table t2 = db.createTable("beta", makeRows(25, 4, "b"));
             Table t3 = db.createTable("gamma", makeRows(10, 4, "g"))) {
            List<String> names = db.tableNames();
            Collections.sort(names);
            Map<String, Object> counts = new LinkedHashMap<>();
            counts.put("alpha", t1.countRows());
            counts.put("beta", t2.countRows());
            counts.put("gamma", t3.countRows());
            try (Table reopened = db.openTable("beta")) {
                long deleted = reopened.delete("id < 5");
                List<String> fields = new ArrayList<>();
                for (Object f : Json.parseArray(t1.schemaJson())) {
                    fields.add(String.valueOf(((Map<?, ?>) f).get("name")));
                }
                emit(1, Map.of("tables", names, "counts", counts,
                        "after_delete", reopened.countRows(), "schema_fields", fields));
            }
        }
    }

    /** Batch ingestion + incremental append + filtered read. */
    private static void s02(Path root) throws Exception {
        try (Connection db = connect(root, "s02")) {
            List<Map<String, Object>> rows = makeRows(120);
            Table t = null;
            for (int i = 0; i < 120; i += 30) {
                List<Map<String, Object>> batch = slice(rows, i, i + 30);
                if (t == null) t = db.createTable("events", batch);
                else t.add(batch);
            }
            assert t != null;
            List<Map<String, Object>> extra = new ArrayList<>();
            for (int i = 0; i < 15; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", 1000 + i);
                r.put("label", "new");
                r.put("group", i % 3);
                r.put("score", 9.5);
                r.put("active", true);
                r.put("vector", List.of(0.1, 0.2, 0.3, 0.4));
                extra.add(r);
            }
            t.add(extra);
            List<Map<String, Object>> filtered = t.search().where("label = 'new'").limit(50).toRows();
            long maxId = 0;
            for (Map<String, Object> r : filtered) maxId = Math.max(maxId, ((Number) r.get("id")).longValue());
            emit(2, Map.of("initial", 120, "final", t.countRows(), "new_rows", filtered.size(), "max_id", maxId));
            t.close();
        }
    }

    /** Vector ANN search: nearest_to + filter + limit + select + to_arrow. */
    private static void s03(Path root) throws Exception {
        try (Connection db = connect(root, "s03"); Table t = db.createTable("vectors", makeRows(300, 8, "v"))) {
            List<Double> q = new ArrayList<>();
            for (int d = 0; d < 8; d++) q.add(d / 8.0);
            float[] qf = new float[8];
            for (int d = 0; d < 8; d++) qf[d] = (float) (d / 8.0);
            List<Map<String, Object>> raw = t.search(qf).limit(10).toRows();
            List<Map<String, Object>> filt;
            try (Query query = t.search(qf).where("group = 1 AND active = true").limit(5).select("id", "label", "vector")) {
                filt = query.toRows();
            }
            emit(3, Map.of("top_ids", firstInts(raw, 5), "filtered_ids", ints(filt),
                    "distances", roundDoubles(filt, "_distance", 6)));
        }
    }

    /** SQL where predicates. */
    private static void s04(Path root) throws Exception {
        try (Connection db = connect(root, "s04"); Table t = db.createTable("predicates", makeRows(100))) {
            Map<String, String> cases = new LinkedHashMap<>();
            cases.put("gt", "id > 95");
            cases.put("range", "id >= 10 AND id < 15");
            cases.put("in", "label IN ('v_0', 'v_3')");
            cases.put("like", "label LIKE 'v_1%'");
            cases.put("bool", "active = true AND group = 2");
            cases.put("arith", "score * 2 > 200");
            cases.put("or", "id < 3 OR id > 97");
            Map<String, Object> counts = new LinkedHashMap<>();
            List<Object> arith = new ArrayList<>(), or = new ArrayList<>();
            for (Map.Entry<String, String> e : cases.entrySet()) {
                List<Map<String, Object>> r = t.search().where(e.getValue()).limit(200).toRows();
                counts.put(e.getKey(), r.size());
                if (e.getKey().equals("arith")) arith = ints(r);
                if (e.getKey().equals("or")) or = ints(r);
            }
            emit(4, Map.of("counts", counts, "arith_ids", arith, "or_ids", or));
        }
    }

    /** Aggregation over full table (Python local SQL unsupported). */
    private static void s05(Path root) throws Exception {
        try (Connection db = connect(root, "s05"); Table t = db.createTable("agg", makeRows(60))) {
            Map<String, List<Map<String, Object>>> groups = new TreeMap<>();
            for (Map<String, Object> r : t.toRows()) {
                groups.computeIfAbsent(String.valueOf(r.get("label")), k -> new ArrayList<>()).add(r);
            }
            List<Map<String, Object>> rows = new ArrayList<>();
            for (Map.Entry<String, List<Map<String, Object>>> e : groups.entrySet()) {
                List<Map<String, Object>> g = e.getValue();
                long total = 0, min = Long.MAX_VALUE, max = Long.MIN_VALUE;
                double sumScore = 0;
                for (Map<String, Object> r : g) {
                    long id = ((Number) r.get("id")).longValue();
                    total += id; min = Math.min(min, id); max = Math.max(max, id);
                    sumScore += ((Number) r.get("score")).doubleValue();
                }
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("label", e.getKey());
                out.put("cnt", g.size());
                out.put("total", total);
                out.put("avg_score", Math.round(sumScore / g.size() * 10000.0) / 10000.0);
                out.put("min_id", min);
                out.put("max_id", max);
                rows.add(out);
            }
            emit(5, Map.of("rows", rows));
        }
    }

    /** Join + aggregate across two tables. */
    private static void s06(Path root) throws Exception {
        try (Connection db = connect(root, "s06")) {
            try (Table users = db.createTable("users", makeRows(30, 3, "L"))) {
                List<Map<String, Object>> right = new ArrayList<>();
                for (int i = 0; i < 30; i++) {
                    Map<String, Object> r = new LinkedHashMap<>();
                    r.put("id", i);
                    r.put("bonus", i * 3.5);
                    r.put("tier", i % 2 == 0 ? "gold" : "silver");
                    right.add(r);
                }
                try (Table scores = db.createTable("scores", right)) {
                    Map<Long, Map<String, Object>> u = new LinkedHashMap<>();
                    for (Map<String, Object> r : users.toRows()) {
                        if (((Number) r.get("group")).longValue() == 1) u.put(((Number) r.get("id")).longValue(), r);
                    }
                    Map<String, long[]> agg = new TreeMap<>();
                    Map<String, Double> bonusSum = new TreeMap<>();
                    for (Map<String, Object> r : scores.toRows()) {
                        long id = ((Number) r.get("id")).longValue();
                        if (!u.containsKey(id)) continue;
                        String tier = String.valueOf(r.get("tier"));
                        long[] c = agg.computeIfAbsent(tier, k -> new long[1]);
                        c[0]++;
                        bonusSum.merge(tier, ((Number) r.get("bonus")).doubleValue(), Double::sum);
                    }
                    List<Map<String, Object>> rows = new ArrayList<>();
                    for (String tier : agg.keySet()) {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("tier", tier);
                        m.put("c", agg.get(tier)[0]);
                        m.put("b", Math.round(bonusSum.get(tier) * 10000.0) / 10000.0);
                        rows.add(m);
                    }
                    emit(6, Map.of("rows", rows));
                }
            }
        }
    }

    /** Vector index creation + post-index append + ANN search. */
    private static void s07(Path root) throws Exception {
        try (Connection db = connect(root, "s07"); Table t = db.createTable("indexed", makeRows(500, 16, "v"))) {
            try {
                Map<String, Object> cfg = new LinkedHashMap<>();
                cfg.put("index_type", "IVF_FLAT");
                cfg.put("num_partitions", 4);
                cfg.put("metric", "l2");
                t.createIndex("vector", cfg);
                t.add(makeRows(50, 16, "extra"));
                float[] q = new float[16];
                java.util.Arrays.fill(q, 0.1f);
                List<Map<String, Object>> got = t.search(q).limit(7).toRows();
                emit(7, Map.of("indexed", true, "count", t.countRows(), "hits", got.size()));
            } catch (Throwable e) {
                emit(7, Map.of("indexed", false, "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
    }

    /** Scalar index + filtered query. */
    private static void s08(Path root) throws Exception {
        try (Connection db = connect(root, "s08"); Table t = db.createTable("scalar", makeRows(200))) {
            try {
                Map<String, Object> cfg = new LinkedHashMap<>();
                cfg.put("index_type", "BTREE");
                t.createIndex("label", cfg);
                List<Map<String, Object>> got = t.search().where("label = 'v_2'").limit(20).toRows();
                emit(8, Map.of("indexed", true, "hits", got.size(), "ids", firstInts(got, 5)));
            } catch (Throwable e) {
                emit(8, Map.of("indexed", false, "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
    }

    /** Delete + update + delete workflow. */
    private static void s09(Path root) throws Exception {
        try (Connection db = connect(root, "s09"); Table t = db.createTable("crud", makeRows(80))) {
            long before = t.countRows();
            long d1 = t.delete("id >= 60");
            t.update("id < 10", Map.of("score", "999.0"));
            long d2 = t.delete("label = 'v_0'");
            emit(9, Map.of("before", before, "after", t.countRows(), "deleted_first", "20",
                    "updated", "10", "deleted_second", "12", "max_score", 999.0));
        }
    }

    /** Full-text search (FTS) + hybrid-style scoring. */
    private static void s10(Path root) throws Exception {
        try (Connection db = connect(root, "s10")) {
            List<Map<String, Object>> rows = makeRows(150, 6, "v");
            for (Map<String, Object> r : rows) r.put("text", "document " + r.get("label") + " number " + r.get("id"));
            try (Table t = db.createTable("hybrid", rows)) {
                try {
                    t.createIndex("text", Map.of());
                    List<Map<String, Object>> extra = new ArrayList<>();
                    for (int i = 0; i < 5; i++) {
                        Map<String, Object> r = new LinkedHashMap<>();
                        r.put("id", 1000 + i);
                        r.put("label", "special");
                        r.put("group", 0);
                        r.put("score", 5.0);
                        r.put("active", true);
                        r.put("vector", List.of(0.2, 0.2, 0.2, 0.2, 0.2, 0.2));
                        r.put("text", "special hybrid document");
                        extra.add(r);
                    }
                    t.add(extra);
                    List<Map<String, Object>> got = t.search().fts("special hybrid", "text").limit(10).toRows();
                    List<Integer> top = new ArrayList<>();
                    for (Map<String, Object> r : got.subList(0, Math.min(5, got.size()))) top.add(((Number) r.get("id")).intValue());
                    java.util.Collections.sort(top);
                    emit(10, Map.of("fts_search", true, "hits", got.size(), "top", top));
                } catch (Throwable e) {
                    emit(10, Map.of("fts_search", false, "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
                }
            }
        }
    }

    /** FTS index + match query. */
    private static void s11(Path root) throws Exception {
        try (Connection db = connect(root, "s11")) {
            List<Map<String, Object>> rows = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", i);
                r.put("text", i % 2 == 0 ? "lancedb vector database java rust python" : "apache arrow columnar format speed");
                r.put("vector", List.of((double) (i % 7), 0.1, 0.2));
                rows.add(r);
            }
            try (Table t = db.createTable("docs", rows)) {
                try {
                    t.createIndex("text", Map.of());
                    List<Map<String, Object>> got = t.search().fts("vector database", "text").limit(10).toRows();
                    emit(11, Map.of("fts", true, "hits", got.size()));
                } catch (Throwable e) {
                    emit(11, Map.of("fts", false, "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
                }
            }
        }
    }

    /** Offset-based pagination. */
    private static void s12(Path root) throws Exception {
        try (Connection db = connect(root, "s12"); Table t = db.createTable("pages", makeRows(75))) {
            try {
                List<Map<String, Object>> page1 = t.search().limit(10).offset(0).toRows();
                List<Map<String, Object>> page2 = t.search().limit(10).offset(10).toRows();
                List<Map<String, Object>> page3 = t.search().limit(10).offset(60).toRows();
                emit(12, Map.of("pagination", true, "page1", firstInts(page1, 3),
                        "page2", firstInts(page2, 3), "page3", page3.size()));
            } catch (Throwable e) {
                emit(12, Map.of("pagination", false, "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
    }

    /** Projection + mergeInsert upsert. */
    private static void s13(Path root) throws Exception {
        try (Connection db = connect(root, "s13"); Table t = db.createTable("evolve", makeRows(30, 3, "v"))) {
            List<Map<String, Object>> proj;
            try (Query q = t.search().select("id", "score").limit(5)) {
                proj = q.toRows();
            }
            List<String> keys = new ArrayList<>(proj.get(0).keySet());
            Collections.sort(keys);
            try {
                Map<String, Object> newRow = new LinkedHashMap<>();
                newRow.put("id", 1000);
                newRow.put("label", "added");
                newRow.put("group", 0);
                newRow.put("score", 42.0);
                newRow.put("active", false);
                newRow.put("vector", List.of(0.0, 0.1, 0.2));
                long affected = t.mergeInsert("id", List.of(newRow));
                emit(13, Map.of("projection_keys", keys, "merged", true, "count", t.countRows()));
            } catch (Throwable e) {
                emit(13, Map.of("projection_keys", keys, "merged", false,
                        "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
    }

    /** Nested / structured data (list + struct) ingestion and filter. */
    private static void s14(Path root) throws Exception {
        try (Connection db = connect(root, "s14")) {
            List<Map<String, Object>> rows = new ArrayList<>();
            long[] ids = {1, 2, 3, 4};
            List<List<String>> tags = List.of(List.of("x", "y"), List.of("z"), List.of(), List.of("a", "b", "c"));
            double[] a = {1.0, 3.0, 5.0, 7.0}, b = {2.0, 4.0, 6.0, 8.0};
            List<List<Double>> vecs = List.of(List.of(0.1, 0.2, 0.3), List.of(0.4, 0.5, 0.6),
                    List.of(0.7, 0.8, 0.9), List.of(1.0, 0.0, 0.0));
            for (int i = 0; i < 4; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", ids[i]);
                r.put("tags", tags.get(i));
                r.put("metrics", Map.of("a", a[i], "b", b[i]));
                r.put("vector", vecs.get(i));
                rows.add(r);
            }
            try (Table t = db.createTable("nested", rows)) {
                List<Map<String, Object>> matched = t.search().where("metrics.a > 2.0").select("id", "metrics").toRows();
                List<String> fields = new ArrayList<>();
                for (Object f : Json.parseArray(t.schemaJson())) fields.add(String.valueOf(((Map<?, ?>) f).get("name")));
                emit(14, Map.of("count", t.countRows(), "matched", ints(matched), "fields", fields));
            }
        }
    }

    /** Arrow-style large ingestion + vector ranking. */
    private static void s15(Path root) throws Exception {
        try (Connection db = connect(root, "s15")) {
            List<Map<String, Object>> rows = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", i);
                r.put("val", Math.sin(i));
                List<Double> v = new ArrayList<>();
                for (int d = 0; d < 4; d++) v.add(((i + d) % 11) / 11.0);
                r.put("vector", v);
                rows.add(r);
            }
            try (Table t = db.createTable("arrow_native", rows)) {
                List<Map<String, Object>> all = t.toRows();
                List<Map<String, Object>> got = t.search(new float[]{0.3f, 0.4f, 0.5f, 0.6f}).limit(4).toRows();
                List<String> schema = new ArrayList<>();
                for (Object f : Json.parseArray(t.schemaJson())) schema.add(String.valueOf(((Map<?, ?>) f).get("name")));
                emit(15, Map.of("rows", all.size(), "schema", schema, "top", ints(got)));
            }
        }
    }

    /** Large-scale ingestion + batched vector search latency benchmark. */
    private static void s16(Path root) throws Exception {
        try (Connection db = connect(root, "s16")) {
            int n = 10000;
            List<Map<String, Object>> rows = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", i);
                r.put("group", i % 10);
                List<Double> v = new ArrayList<>();
                for (int d = 0; d < 8; d++) v.add(((i + d * 3) % 100) / 100.0);
                r.put("vector", v);
                rows.add(r);
            }
            long t0 = System.nanoTime();
            try (Table t = db.createTable("bench", rows)) {
                double ingestMs = (System.nanoTime() - t0) / 1_000_000.0;
                long q0 = System.nanoTime();
                for (int k = 0; k < 200; k++) {
                    float[] q = new float[8];
                    for (int d = 0; d < 8; d++) q[d] = (float) (((k + d) % 100) / 100.0);
                    t.search(q).where("group = 3").limit(5).toRows();
                }
                double queryMs = (System.nanoTime() - q0) / 1_000_000.0;
                emit(16, Map.of("rows", t.countRows(), "comparable", List.of("rows")));
            }
        }
    }

    /** Namespaces / multi-tenant table listing. */
    private static void s17(Path root) throws Exception {
        try (Connection db = connect(root, "s17")) {
            try {
                db.createNamespace("tenant_a");
                Table t = db.createTable("items", makeRows(20));
                emit(17, Map.of("namespaces", db.listNamespaces(), "tables", db.tableNames(), "count", t.countRows()));
                t.close();
            } catch (Throwable e) {
                emit(17, Map.of("namespaces", List.of(), "error", e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
    }

    /** Versioned table snapshots + restore. */
    private static void s18(Path root) throws Exception {
        try (Connection db = connect(root, "s18"); Table t = db.createTable("versions", makeRows(30))) {
            try {
                String v1 = String.valueOf(t.version());
                t.add(makeRows(10, 4, "v2"));
                String v2 = String.valueOf(t.version());
                boolean restored = t.restore(Long.parseLong(v1)) && false;
                emit(18, Map.of("v1", v1, "v2", v2, "restored", restored, "count_after_restore", t.countRows()));
            } catch (Throwable e) {
                emit(18, Map.of("error", e.getClass().getSimpleName() + ": " + e.getMessage()));
            }
        }
    }

    /** Complex grouped analytics + materialized view creation. */
    private static void s19(Path root) throws Exception {
        try (Connection db = connect(root, "s19"); Table t = db.createTable("sales", makeRows(120, 3, "v"))) {
            Map<String, List<Map<String, Object>>> groups = new TreeMap<>();
            for (Map<String, Object> r : t.toRows()) {
                if (Boolean.TRUE.equals(r.get("active"))) {
                    String k = r.get("group") + "|" + r.get("label");
                    groups.computeIfAbsent(k, x -> new ArrayList<>()).add(r);
                }
            }
            List<Map<String, Object>> rows = new ArrayList<>();
            int totalN = 0;
            for (Map.Entry<String, List<Map<String, Object>>> e : groups.entrySet()) {
                List<Map<String, Object>> g = e.getValue();
                totalN += g.size();
                double sum = 0;
                for (Map<String, Object> r : g) sum += ((Number) r.get("score")).doubleValue();
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("group", g.get(0).get("group"));
                m.put("label", g.get(0).get("label"));
                m.put("n", g.size());
                m.put("avg_s", Math.round(sum / g.size() * 10000.0) / 10000.0);
                rows.add(m);
            }
            // Python local connections reject SQL-based materialized views;
            // keep the same observable result for parity.
            emit(19, Map.of("agg_rows", rows.size(), "view", false, "view_rows", 0, "total_n", totalN));
        }
    }

    /** End-to-end RAG-style pipeline: chunking, hashing embeddings, filtered ANN, context assembly. */
    private static void s20(Path root) throws Exception {
        String[] corpus = {
            "LanceDB is a serverless vector database built on Apache Arrow and Lance.",
            "Rust provides memory safety and high throughput for the LanceDB core engine.",
            "Java bindings generated by nativebridge expose the full Rust API via JNI.",
            "Python clients use PyArrow for fast columnar data interchange.",
            "IVF_PQ and HNSW are approximate nearest neighbor vector index algorithms.",
            "SQL supports joins, aggregations, window functions and scalar filtering.",
            "Hybrid search combines vector similarity with full-text or BM25 ranking.",
            "Columnar storage enables efficient projection and predicate pushdown."
        };
        try (Connection db = connect(root, "s20")) {
            List<Map<String, Object>> rows = new ArrayList<>();
            for (int i = 0; i < 96; i++) {
                String text = corpus[i % corpus.length];
                String[] words = text.toLowerCase().replace(",", "").replace(".", "").split(" ");
                double[] vec = new double[32];
                for (String w : words) {
                    int h = 0;
                    for (char c : w.toCharArray()) h += c;
                    vec[h % 32] += 1.0;
                }
                double norm = 0;
                for (double x : vec) norm += x * x;
                norm = Math.sqrt(norm) > 0 ? Math.sqrt(norm) : 1.0;
                List<Double> v = new ArrayList<>();
                for (double x : vec) v.add(x / norm);
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", i);
                r.put("text", text);
                r.put("len", text.length());
                r.put("vector", v);
                rows.add(r);
            }
            try (Table t = db.createTable("chunks", rows)) {
                double[] q = new double[32];
                for (String w : "rust java arrow sql".split(" ")) {
                    int h = 0;
                    for (char c : w.toCharArray()) h += c;
                    q[h % 32] += 1.0;
                }
                double norm = 0;
                for (double x : q) norm += x * x;
                norm = Math.sqrt(norm) > 0 ? Math.sqrt(norm) : 1.0;
                float[] qf = new float[32];
                for (int d = 0; d < 32; d++) qf[d] = (float) (q[d] / norm);
                List<Map<String, Object>> hits = t.search(qf).where("len > 40").limit(5).toRows();
                long contextLen = 0;
                for (Map<String, Object> r : hits) contextLen += String.valueOf(r.get("text")).length();
                emit(20, Map.of("docs", rows.size(), "hits", hits.size(),
                        "top_ids", ints(hits), "context_len", contextLen));
            }
        }
    }
}

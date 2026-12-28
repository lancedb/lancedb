// Python API parity example for LanceDB Java nativebridge bindings.
package org.bytedeco.lancedb.examples;

import org.bytedeco.lancedb.Connection;
import org.bytedeco.lancedb.LanceDB;
import org.bytedeco.lancedb.Query;
import org.bytedeco.lancedb.Table;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Mirrors the canonical LanceDB Python quickstart. */
public final class PythonApiParityExample {
    public static void main(String[] args) throws Exception {
        Path dir = args.length > 0 ? Path.of(args[0]) : Files.createTempDirectory("lancedb-java-parity-");
        System.out.println("LanceDB Java version: " + LanceDB.version());
        try (Connection db = LanceDB.connect(dir.toAbsolutePath().toString())) {
            List<Map<String, Object>> rows = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id", i);
                row.put("category", i % 2 == 0 ? "even" : "odd");
                row.put("vector", new float[]{i * 0.01f, (100 - i) * 0.01f, 0.5f});
                rows.add(row);
            }
            Table table = db.createTable("items", rows);
            System.out.println("table name: " + table.name());
            System.out.println("count_rows: " + table.countRows());
            System.out.println("table_names: " + db.tableNames());
            System.out.println("schema: " + table.schemaJson());

            // Python: table.search([0.0, 1.0, 0.5]).where("id > 10").limit(5).to_arrow()
            try (Query q = table.search(new float[]{0.0f, 1.0f, 0.5f})
                    .where("id > 10")
                    .limit(5)
                    .select("id", "category")) {
                List<Map<String, Object>> result = q.toRows();
                System.out.println("search result rows: " + result.size());
                for (Map<String, Object> r : result) System.out.println("  " + r);
            }

            // Python: table.to_arrow()
            System.out.println("to_arrow rows: " + table.toRows().size());
            table.close();
        }
        System.out.println("Parity example complete.");
    }
}

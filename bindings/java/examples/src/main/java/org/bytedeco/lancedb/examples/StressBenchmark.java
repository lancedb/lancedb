// Throughput and latency stress benchmark for LanceDB Java nativebridge bindings.
package org.bytedeco.lancedb.examples;

import org.bytedeco.lancedb.Connection;
import org.bytedeco.lancedb.LanceDB;
import org.bytedeco.lancedb.Table;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Stress test measuring write throughput, concurrent query throughput, and p50/p99 latency. */
public final class StressBenchmark {
    public static void main(String[] args) throws Exception {
        int rows = args.length > 0 ? Integer.parseInt(args[0]) : 10000;
        int threads = args.length > 1 ? Integer.parseInt(args[1]) : 4;
        int queriesPerThread = args.length > 2 ? Integer.parseInt(args[2]) : 200;
        Path dir = Files.createTempDirectory("lancedb-java-bench-");

        long t0 = System.nanoTime();
        try (Connection db = LanceDB.connect(dir.toAbsolutePath().toString())) {
            long connectMs = (System.nanoTime() - t0) / 1_000_000;
            List<Map<String, Object>> batch = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", i);
                r.put("category", "cat-" + (i % 16));
                float[] v = new float[32];
                for (int d = 0; d < v.length; d++) v[d] = (float) Math.sin((i + 1) * (d + 1) * 0.001);
                r.put("vector", v);
                batch.add(r);
            }
            long w0 = System.nanoTime();
            Table table = db.createTable("bench", batch);
            long writeMs = (System.nanoTime() - w0) / 1_000_000;
            System.out.printf("connect=%d ms%n", connectMs);
            System.out.printf("create_table rows=%d time=%d ms throughput=%.1f rows/s%n",
                    rows, writeMs, rows * 1000.0 / Math.max(1, writeMs));

            AtomicLong ok = new AtomicLong();
            AtomicLong errors = new AtomicLong();
            long[] latencies = new long[threads * queriesPerThread];
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            long q0 = System.nanoTime();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < queriesPerThread; i++) {
                            long s = System.nanoTime();
                            try (var q = table.search(new float[32]).limit(10)) {
                                q.toRows();
                                ok.incrementAndGet();
                            } catch (Exception e) {
                                errors.incrementAndGet();
                            }
                            latencies[tid * queriesPerThread + i] = (System.nanoTime() - s) / 1000;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            done.await();
            long qMs = (System.nanoTime() - q0) / 1_000_000;
            pool.shutdown();
            pool.awaitTermination(30, TimeUnit.SECONDS);
            java.util.Arrays.sort(latencies);
            int n = latencies.length;
            System.out.printf("queries=%d errors=%d time=%d ms throughput=%.1f qps p50=%d us p99=%d us%n",
                    ok.get(), errors.get(), qMs, ok.get() * 1000.0 / Math.max(1, qMs),
                    latencies[n / 2], latencies[Math.min(n - 1, (int) (n * 0.99))]);
            table.close();
        }
    }
}

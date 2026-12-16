// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  MeterProvider,
  type MetricData,
  MetricReader,
} from "@opentelemetry/sdk-metrics";
import * as tmp from "tmp";
import { connect, instrumentLanceDbMetrics } from "../lancedb";
// snapshotLancedbMetrics is internal plumbing (not part of the public API), so
// it is imported from the native module rather than the package entry point.
import { snapshotLancedbMetrics } from "../lancedb/native";

// The native recorder is process-global, so only the integration test installs it.

// A minimal pull-based reader whose `collect()` we drive directly, invoking the
// observable-instrument callbacks. `@opentelemetry/sdk-metrics` ships no
// in-memory reader, so we subclass the abstract base.
class TestMetricReader extends MetricReader {
  protected async onForceFlush(): Promise<void> {
    // no-op: collection is driven directly via collect()
  }
  protected async onShutdown(): Promise<void> {
    // no-op: nothing to release
  }
}

async function metricsByName(
  reader: TestMetricReader,
): Promise<Map<string, MetricData>> {
  const collected = await reader.collect();
  const result = new Map<string, MetricData>();
  for (const scope of collected.resourceMetrics.scopeMetrics) {
    for (const metric of scope.metrics) {
      result.set(metric.descriptor.name, metric);
    }
  }
  return result;
}

describe("OpenTelemetry metrics bridge", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("snapshot is safe to call regardless of install state", () => {
    expect(Array.isArray(snapshotLancedbMetrics())).toBe(true);
  });

  it("exports object store metrics via observable instruments", async () => {
    const reader = new TestMetricReader();
    const provider = new MeterProvider({ readers: [reader] });
    expect(instrumentLanceDbMetrics(provider)).toBe(true);

    // Generate object store activity on the local filesystem (scheme "file").
    const db = await connect(tmpDir.name);
    const data = Array.from({ length: 256 }, (_, i) => ({ id: i }));
    const table = await db.createTable("t", data);
    expect(await table.countRows()).toBe(256);

    const metrics = await metricsByName(reader);

    const requests = metrics.get("lance_object_store_requests_total");
    expect(requests).toBeDefined();
    // biome-ignore lint/suspicious/noExplicitAny: SDK point shape
    const requestPoints = (requests!.dataPoints as any[]) ?? [];
    expect(requestPoints.length).toBeGreaterThan(0);
    for (const p of requestPoints) {
      // Labelled by `operation` and `base` (the store scheme by default).
      expect(p.attributes).toHaveProperty("base");
      expect(p.attributes).toHaveProperty("operation");
    }
    const totalRequests = requestPoints.reduce((acc, p) => acc + p.value, 0);
    expect(totalRequests).toBeGreaterThan(0);

    // Histograms are decomposed into bucket / count / sum observable counters.
    const bucket = metrics.get(
      "lance_object_store_request_duration_seconds_bucket",
    );
    expect(bucket).toBeDefined();
    // biome-ignore lint/suspicious/noExplicitAny: SDK point shape
    const bucketPoints = (bucket!.dataPoints as any[]) ?? [];
    expect(bucketPoints.length).toBeGreaterThan(0);
    expect(bucketPoints.every((p) => "le" in p.attributes)).toBe(true);
    // The implicit +Inf bucket must be present.
    expect(bucketPoints.some((p) => p.attributes.le === "+Inf")).toBe(true);

    const count = metrics.get(
      "lance_object_store_request_duration_seconds_count",
    );
    expect(count).toBeDefined();
    // biome-ignore lint/suspicious/noExplicitAny: SDK point shape
    const countPoints = (count!.dataPoints as any[]) ?? [];
    expect(countPoints.reduce((acc, p) => acc + p.value, 0)).toBeGreaterThan(0);

    const sum = metrics.get("lance_object_store_request_duration_seconds_sum");
    expect(sum).toBeDefined();
    // biome-ignore lint/suspicious/noExplicitAny: SDK point shape
    const sumPoints = (sum!.dataPoints as any[]) ?? [];
    expect(sumPoints.reduce((acc, p) => acc + p.value, 0)).toBeGreaterThan(0);

    // Unit handling: only `_sum` keeps the histogram's unit (seconds); `_bucket`
    // and `_count` observe cumulative counts and are unitless.
    expect(sum!.descriptor.unit).toBe("s");
    expect(bucket!.descriptor.unit).toBe("");
    expect(count!.descriptor.unit).toBe("");

    await provider.shutdown();
  });
});

it("collects every instrument from one fresh snapshot per collection", async () => {
  const counter = "test_counter";
  const gauge = "test_gauge";
  const histogram = "test_histogram";
  let generation = 0;
  const snapshot = jest.fn(() => {
    const value = ++generation;
    return [
      { name: counter, value, attributes: {} },
      { name: gauge, value: value * 2, attributes: {} },
      {
        name: histogram,
        buckets: [{ le: "+Inf", cumulativeCount: value }],
        count: value,
        sum: value * 3,
        attributes: {},
      },
    ];
  });

  const reader = new TestMetricReader();
  const provider = new MeterProvider({ readers: [reader] });
  try {
    jest.isolateModules(() => {
      jest.doMock("../lancedb/native", () => ({
        registerLancedbMetricsRecorder: () => true,
        lancedbMetricsCatalog: () => [
          { name: counter, kind: "counter", description: "Test counter" },
          { name: gauge, kind: "gauge", description: "Test gauge" },
          { name: histogram, kind: "histogram", description: "Test histogram" },
        ],
        snapshotLancedbMetrics: snapshot,
      }));
      try {
        const { instrumentLanceDbMetrics } =
          jest.requireActual<typeof import("../lancedb/otel")>(
            "../lancedb/otel",
          );
        expect(instrumentLanceDbMetrics(provider)).toBe(true);
      } finally {
        jest.dontMock("../lancedb/native");
      }
    });

    for (const value of [1, 2]) {
      const metrics = await metricsByName(reader);
      expect(metrics.get(counter)?.dataPoints).toMatchObject([{ value }]);
      expect(metrics.get(gauge)?.dataPoints).toMatchObject([
        { value: value * 2 },
      ]);
      expect(metrics.get(`${histogram}_bucket`)?.dataPoints).toMatchObject([
        { value, attributes: { le: "+Inf" } },
      ]);
      expect(metrics.get(`${histogram}_count`)?.dataPoints).toMatchObject([
        { value },
      ]);
      expect(metrics.get(`${histogram}_sum`)?.dataPoints).toMatchObject([
        { value: value * 3 },
      ]);
      expect(snapshot).toHaveBeenCalledTimes(value);
    }
  } finally {
    await provider.shutdown();
  }
});

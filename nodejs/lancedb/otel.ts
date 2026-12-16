// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  type BatchObservableResult,
  type MeterProvider,
  type Observable,
  metrics,
} from "@opentelemetry/api";

import {
  type MetricPoint,
  lancedbMetricsCatalog,
  registerLancedbMetricsRecorder,
  snapshotLancedbMetrics,
} from "./native";

let instrumented = false;

/**
 * Register LanceDB metrics as OpenTelemetry observable instruments.
 *
 * Installs a process-global metrics recorder and creates one observable
 * instrument per LanceDB metric (currently object store request counts, bytes,
 * latency, errors, and throttles) on the given (or global) `MeterProvider`. The
 * configured `MetricReader` then collects them on its own schedule.
 *
 * Counters and gauges map directly to observable counters/gauges. Because
 * OpenTelemetry has no asynchronous histogram instrument, each histogram is
 * exported Prometheus-style as cumulative `le` bucket counts (`<name>_bucket`,
 * with an `le` attribute) plus `<name>_count` and `<name>_sum`.
 *
 * Requires `@opentelemetry/api` (a dependency) and, to actually export, an
 * OpenTelemetry SDK such as `@opentelemetry/sdk-metrics`.
 *
 * @param meterProvider The provider to register instruments on. Defaults to the
 *   global provider from `@opentelemetry/api`.
 * @returns `true` if the recorder is installed and instruments are registered.
 *   `false` if a different `metrics` recorder is already installed in this
 *   process (only one global recorder is permitted), in which case a warning is
 *   emitted and no instruments are created. Calling this more than once is safe;
 *   instruments are created only on the first successful call.
 */
export function instrumentLanceDbMetrics(
  meterProvider?: MeterProvider,
): boolean {
  if (!registerLancedbMetricsRecorder()) {
    console.warn(
      "Could not install the LanceDB metrics recorder: another `metrics` " +
        "recorder is already installed in this process. LanceDB metrics will " +
        "not be exported via OpenTelemetry.",
    );
    return false;
  }

  if (instrumented) {
    return true;
  }

  const provider = meterProvider ?? metrics.getMeterProvider();
  const meter = provider.getMeter("lancedb");

  const observables: Observable[] = [];
  const observePoint = new Map<
    string,
    (result: BatchObservableResult, point: MetricPoint) => void
  >();

  for (const desc of lancedbMetricsCatalog()) {
    const unit = desc.unit ?? "";
    const options = { unit, description: desc.description };
    if (desc.kind === "counter" || desc.kind === "gauge") {
      const instrument =
        desc.kind === "counter"
          ? meter.createObservableCounter(desc.name, options)
          : meter.createObservableGauge(desc.name, options);
      observables.push(instrument);
      observePoint.set(desc.name, (result, point) => {
        if (point.value != null) {
          result.observe(instrument, point.value, point.attributes);
        }
      });
    } else if (desc.kind === "histogram") {
      // Only the sum carries the measured quantity's unit.
      const bucket = meter.createObservableCounter(`${desc.name}_bucket`, {
        description: `${desc.description} (cumulative buckets)`,
      });
      const count = meter.createObservableCounter(`${desc.name}_count`, {
        description: `${desc.description} (count)`,
      });
      const sum = meter.createObservableCounter(`${desc.name}_sum`, {
        unit,
        description: `${desc.description} (sum)`,
      });
      observables.push(bucket, count, sum);
      observePoint.set(desc.name, (result, point) => {
        for (const entry of point.buckets ?? []) {
          result.observe(bucket, entry.cumulativeCount, {
            ...point.attributes,
            le: entry.le,
          });
        }
        if (point.count != null) {
          result.observe(count, point.count, point.attributes);
        }
        if (point.sum != null) {
          result.observe(sum, point.sum, point.attributes);
        }
      });
    }
  }

  if (observables.length > 0) {
    meter.addBatchObservableCallback((result) => {
      for (const point of snapshotLancedbMetrics()) {
        observePoint.get(point.name)?.(result, point);
      }
    }, observables);
  }

  instrumented = true;
  return true;
}

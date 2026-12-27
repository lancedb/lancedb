// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { writeFile } from "node:fs/promises";
import { Table as ArrowTable, tableFromIPC } from "apache-arrow";
import { decodeCleanupResult } from "./cleanup";
import { decodeCompactionResult } from "./compaction";
import { bindErrorTranslator } from "./errors";
import { decodeRefreshColumnJobResult } from "./function_recovery";
import type { JobFailureInfo, Job as NativeJob } from "./native";
import { decodePrewarmDataResult } from "./prewarm";
import {
  type FunctionProfile,
  type FunctionProfileOptions,
  type FunctionProfileWaitOptions,
  decodeFunctionProfile,
  validateProfileOptions,
} from "./profiling";

/** Which of a job's events {@link Job.events} returns. */
export interface JobEventsOptions {
  /** Maximum event rows to return, up to the server maximum of 10,000. */
  limit?: number;
  /** SQL-like filter over the event columns. */
  filter?: string;
  /** Opaque continuation from the preceding page's schema metadata. */
  pageToken?: string;
}

/**
 * A forward-compatible structured progress snapshot for a server-side job.
 *
 * Fields are optional because older servers and different job types report
 * different counters. A missing counter is unknown; it is not zero.
 */
export interface JobProgress {
  /** Lifecycle state, including states from newer servers. */
  state?: string;
  /** Coarse server-derived phase, including phases from newer servers. */
  phase?: string | null;
  /** Whether an operator has parked the job. */
  paused?: boolean;
  /**
   * Planned, computed, skipped, remaining, and failed row counters, when the
   * server reports them.
   */
  // biome-ignore lint/style/useNamingConvention: server wire format
  rows_planned?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  rows_computed?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  rows_skipped?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  rows_remaining?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  rows_failed?: number | null;
  /** Maintenance work observations; rewritten rows are not committed rows. */
  // biome-ignore lint/style/useNamingConvention: server wire format
  groups_planned?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  groups_completed?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  rows_rewritten?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  executors_targeted?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  executors_completed?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  executors_partial?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  executors_active?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  executors_failed?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  fragments_selected?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  ranges_completed?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  ranges_planned?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  bytes_read?: number | null;
  /** Execution identity and sample time used for client-side ETA derivation. */
  // biome-ignore lint/style/useNamingConvention: server wire format
  execution_epoch?: number | null;
  // biome-ignore lint/style/useNamingConvention: server wire format
  sample_at_millis?: number | null;
  /** Best-effort remaining milliseconds, present only for a reliable sample. */
  // biome-ignore lint/style/useNamingConvention: server wire format
  estimated_remaining_time_millis?: number;
  /** Retain job-type-specific and newer-server fields without interpretation. */
  [field: string]: unknown;
}

/** Callback for progress snapshots observed while waiting for a job. */
export type JobProgressCallback = (progress: JobProgress) => void;

/** Client-side controls for waiting without cancelling the underlying job. */
export interface JobWaitOptions {
  /**
   * Maximum wait in milliseconds, including status requests and polling backoff.
   * Must be a nonnegative safe integer. Omit to wait indefinitely; zero allows
   * only an immediately ready result.
   */
  timeoutMs?: number;
  /** Observe progress using the same poller that waits for completion. */
  onProgress?: JobProgressCallback;
}
/** Detailed lifecycle state. Unrecognized future values remain strings. */
export type JobState =
  | "created"
  | "queued"
  | "in_progress"
  | "succeeded"
  | "failed"
  | "canceled"
  | "timed_out"
  | (string & {});

/**
 * A handle to an operation that may still be running.
 *
 * The operation may already be complete when the handle is created.
 *
 * The detail getters read what the handle last observed. Submitting an
 * operation returns only a job id, so populating them eagerly would cost an
 * extra round trip on every call:
 *
 * - {@link Job.refresh} and {@link Job.status} fetch the whole record.
 * - {@link Job.wait} records the terminal state it establishes, but not the
 *   rest of the record.
 * - Registry details are null until one of those runs. Query handles report
 *   jobType "query" immediately.
 *
 * @hideconstructor
 */
export class Job<T = void> {
  private readonly inner: NativeJob;

  private readonly resultDecoder?: (value: unknown) => T;

  constructor(inner: NativeJob, resultDecoder?: (value: unknown) => T) {
    this.inner = bindErrorTranslator(inner);
    this.resultDecoder =
      resultDecoder ??
      (inner.jobType === "prewarm_page_cache"
        ? (decodePrewarmDataResult as (value: unknown) => T)
        : inner.jobType === "compact"
          ? (decodeCompactionResult as (value: unknown) => T)
          : inner.jobType === "cleanup"
            ? (decodeCleanupResult as (value: unknown) => T)
            : inner.jobType === "function_refresh" ||
                inner.jobType === "computed_refresh" ||
                inner.jobType === "refresh_column"
              ? (decodeRefreshColumnJobResult as (value: unknown) => T)
              : undefined);
  }

  /**
   * Identifies the operation on the server that is running it.
   *
   * Registry handles expose a registry job ID; query handles expose a
   * connection-scoped SQL query UUID string. Local handles have no ID.
   * Query handles report jobType "query". Their IDs are not registry IDs or
   * durable resume tokens.
   */
  get id(): string | null {
    return this.inner.id ?? null;
  }

  /**
   * Identity of the selected attempt last observed by this handle.
   * For operation handles, `refresh()` or `status()` can select a different
   * attempt while `id` stays unchanged. Save this value after refreshing and
   * use it throughout paged diagnostics. Local IDs cannot be reopened on a server.
   */
  get jobId(): string | null {
    return this.inner.jobId ?? null;
  }

  /** Root of the explicit retry lineage, when reported. */
  get operationId(): string | null {
    return this.inner.operationId ?? null;
  }

  /** One-based attempt ordinal. Worker replacement does not increment it. */
  get attempt(): number | null {
    return this.inner.attempt ?? null;
  }

  /** Immediate predecessor attempt, when reported. */
  get retryOf(): string | null {
    return this.inner.retryOf ?? null;
  }

  /** Detailed state last observed; unknown values never establish success. */
  get lifecycleState(): JobState | null {
    return this.inner.lifecycleState ?? null;
  }

  /** Source snapshot pinned for this attempt, when reported. */
  get sourceTableVersion(): number | null {
    return this.inner.sourceTableVersion ?? null;
  }

  /** Most recent execution's fencing token, when reported. */
  get executionEpoch(): number | null {
    return this.inner.executionEpoch ?? null;
  }

  /** Refresh and return the detailed lifecycle state. */
  async statusTyped(): Promise<JobState> {
    const state = await this.status();
    if (this.lifecycleState !== null) return this.lifecycleState;
    if (state === "running") return "in_progress";
    if (state === "finished") return "succeeded";
    if (state === "cancelled") return "canceled";
    return state;
  }

  /** The last observed lifecycle state, without contacting the backend. */
  get state(): string | null {
    return this.inner.state ?? null;
  }

  /**
   * "query" immediately for SQL-backed handles; otherwise the cached
   * server-reported job type. Null for in-process handles.
   */
  get jobType(): string | null {
    return this.inner.jobType ?? null;
  }

  /** When the job was created, in milliseconds since the epoch. */
  get creationMs(): number | null {
    return this.inner.creationMs ?? null;
  }

  /** The job-type-specific specification it was submitted with. */
  // biome-ignore lint/suspicious/noExplicitAny: shape varies by job type
  get spec(): any | null {
    return parseJson(this.inner.specJson);
  }

  /**
   * The job-type-specific terminal result. Null until the job succeeds, so a
   * job that never terminates reports its progress through {@link Job.events}
   * instead.
   */
  // biome-ignore lint/suspicious/noExplicitAny: shape varies by job type
  get result(): any | null {
    return parseJson(this.inner.resultJson);
  }

  /** Why the job failed, when it failed and the server reports a reason. */
  get failure(): JobFailureInfo | null {
    return this.inner.failure ?? null;
  }

  /**
   * The current status, usually "running", "finished", "failed", or "cancelled".
   * A Function refresh waiting for execution workers reports "waiting_for_capacity".
   *
   * A point snapshot; unlike {@link Job.wait} it does not block or reject on a
   * terminal failure state. Also refreshes the getters above.
   */
  async status(): Promise<string> {
    return this.inner.status();
  }

  /**
   * Fetch a structured progress snapshot.
   *
   * Registry jobs include lifecycle and queue metadata even when their job
   * type does not report counters. The returned object is forward-compatible
   * with newer servers and job types. In-process operations return null.
   */
  async progress(): Promise<JobProgress | null> {
    const progress = await this.inner.progress();
    return progress === null ? null : this.enrichProgress(progress);
  }

  /**
   * Wait until the operation reaches a terminal state.
   *
   * The optional callback observes the same snapshots fetched by the backend
   * poller that drives completion; it does not start another poller. Without a
   * callback, this preserves the original wait behavior. The callback is
   * invoked synchronously and its return value is not awaited. If it throws
   * or returns a promise that rejects, the error is logged with
   * `console.warn` and waiting continues.
   *
   * Pass an options object to set a client-side timeout. Expiry rejects with an
   * error and stops this wait, including pending status requests and backoff.
   * The operation continues; use the same handle to wait again. Registry jobs
   * can also be reopened with `Connection.openJob`; query IDs cannot.
   *
   * @example
   * ```ts
   * const result = await job.wait({ timeoutMs: 60_000, onProgress: console.log });
   * ```
   */
  async wait(
    optionsOrProgress?: JobWaitOptions | JobProgressCallback,
  ): Promise<T> {
    const options: JobWaitOptions =
      typeof optionsOrProgress === "function"
        ? { onProgress: optionsOrProgress }
        : (optionsOrProgress ?? {});
    if (typeof options !== "object" || Array.isArray(options)) {
      throw new TypeError(
        "wait expects an options object or a progress callback",
      );
    }
    for (const key of Object.keys(options)) {
      if (key !== "timeoutMs" && key !== "onProgress") {
        throw new TypeError(`Unknown job wait option: ${key}`);
      }
    }
    const { timeoutMs, onProgress: progressCallback } = options;
    if (
      timeoutMs !== undefined &&
      (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0)
    ) {
      throw new RangeError("timeoutMs must be a nonnegative safe integer");
    }
    if (
      progressCallback !== undefined &&
      typeof progressCallback !== "function"
    ) {
      throw new TypeError("onProgress must be a function");
    }
    const reportProgressError = (error: unknown) => {
      console.warn("Job progress callback threw:", error);
    };
    const callback =
      progressCallback === undefined
        ? undefined
        : (progress: Record<string, unknown>) => {
            try {
              const result = progressCallback(this.enrichProgress(progress));
              if (result !== undefined) {
                void Promise.resolve(result).catch(reportProgressError);
              }
            } catch (error) {
              reportProgressError(error);
            }
          };
    if (this.resultDecoder !== undefined) {
      return this.resultDecoder(
        await this.inner.waitResult(callback, timeoutMs),
      );
    }
    await this.inner.wait(callback, timeoutMs);
    return undefined as T;
  }

  /** Request cancellation. Cancelling a finished operation is a no-op. */
  async cancel(): Promise<void> {
    return this.inner.cancel();
  }

  /** Select this exact attempt's pinned successor. Requires backend support. */
  async retry(): Promise<Job<T>> {
    return new Job<T>(await this.inner.retry(), this.resultDecoder);
  }

  /**
   * Ask the backend for this job's current state, and for a server-side job
   * its full record, then cache it for the getters above.
   */
  async refresh(): Promise<void> {
    return this.inner.refresh();
  }

  /**
   * This job's recorded lifecycle events.
   *
   * Where the getters above report a terminal result only once the job reaches
   * one, events are written as the job runs and outlive the workers that
   * produced them. A distributed job records a `claim`/`claim_complete` pair
   * per unit of work, each carrying `rows_processed`, so a job that never
   * finishes still accounts for what it did.
   *
   * The server caps results at 1000 rows by default and 10,000 at most, and
   * truncates without saying so, so pass `limit` for a job that emits an event
   * per fragment. `filter` is a SQL-like expression over the `state`,
   * `updated_by`, `emitted_from`, `emitted_by`, and `claim_entity` columns.
   */
  async events(options?: JobEventsOptions): Promise<ArrowTable> {
    const limit = options?.limit;
    if (
      limit !== undefined &&
      (!Number.isInteger(limit) || limit < 0 || limit > 0xffffffff)
    ) {
      throw new RangeError("limit must be an integer between 0 and 4294967295");
    }
    const buf = await this.inner.events(
      limit,
      options?.filter,
      options?.pageToken,
    );
    if (buf.length === 0) {
      return new ArrowTable();
    }
    return tableFromIPC(buf);
  }

  /** Walk retained history one page at a time using the server's continuation. */
  async *history(options?: JobEventsOptions): AsyncGenerator<ArrowTable> {
    let pageToken = options?.pageToken;
    const seenTokens = new Set<string>();
    for (;;) {
      if (pageToken !== undefined) {
        if (seenTokens.has(pageToken))
          throw new Error("Job history repeated its page token");
        seenTokens.add(pageToken);
      }
      const page = await this.events({
        limit: options?.limit,
        filter: options?.filter,
        pageToken,
      });
      yield page;
      pageToken = page.schema.metadata.get(
        "lancedb.job_coordinator.page_token",
      );
      if (pageToken === undefined) return;
    }
  }

  /**
   * Request a profile of a running Enterprise Function worker session.
   * Returns the accepted identity without waiting for recording to finish.
   * Requires System Operate permission and server profiling support. The server
   * pins the worker, Python session and execution epoch. One capture per job
   * can be active. Captures add workload-dependent overhead.
   *
   * GPU tracing requires initialized PyTorch CUDA/CUPTI. CPU sampling requires
   * readable per-thread procfs and is unavailable in dedicated sandboxes.
   *
   * @example
   * ```ts
   * const profile = await job.captureProfile("worker-id", {
   *   kind: "gpu", durationSeconds: 2,
   * });
   * await job.waitForProfile(profile.profileId, { timeoutMs: 60_000 });
   * await job.exportProfile(profile.profileId, "gpu.trace.json");
   * ```
   */
  async captureProfile(
    workerId: string,
    options: FunctionProfileOptions = {},
  ): Promise<FunctionProfile> {
    validateProfileOptions(options, ["kind", "durationSeconds", "sessionSlot"]);
    const kind = options.kind ?? "cpu";
    if (!["cpu", "gpu", "memory"].includes(kind)) {
      throw new TypeError("kind must be cpu, memory or gpu");
    }
    return decodeFunctionProfile(
      await this.inner.captureProfile(
        workerId,
        kind,
        options.durationSeconds,
        options.sessionSlot,
      ),
    );
  }

  /**
   * Fetch capture identity and status, including retained lookup after refresh.
   * Failed captures return status "failed" with the server's error reason.
   * This never changes the parent job's cached state.
   */
  async profileStatus(profileId: string): Promise<FunctionProfile> {
    return decodeFunctionProfile(await this.inner.profileStatus(profileId));
  }

  /**
   * Wait for a capture with a configurable timeout and polling cadence.
   * Defaults to 60 seconds with two seconds between requests. A timeout stops
   * only this wait; the capture and Function refresh continue. A failed capture
   * rejects with its server-reported reason. Keep its ID to wait again.
   */
  async waitForProfile(
    profileId: string,
    options: FunctionProfileWaitOptions = {},
  ): Promise<FunctionProfile> {
    validateProfileOptions(options, ["timeoutMs", "pollIntervalMs"]);
    return decodeFunctionProfile(
      await this.inner.waitForProfile(
        profileId,
        options.timeoutMs,
        options.pollIntervalMs,
      ),
    );
  }

  /**
   * Retrieve a completed capture's actual JSON: speedscope for CPU,
   * tracemalloc for Python allocations, or Chrome Trace Event JSON for GPU.
   * Truncation flags are preserved. Retention is at most one hour and eight
   * captures per job, until earlier scratch reclamation or archival.
   * Permission, expired-artifact and unsupported-server errors propagate.
   */
  async profileArtifact(profileId: string): Promise<Record<string, unknown>> {
    return JSON.parse(await this.inner.profileArtifact(profileId));
  }

  /**
   * Write a completed capture's JSON after successful retrieval. Open CPU
   * exports in speedscope and GPU exports in Perfetto. GPU activity durations
   * can overlap and are not utilization; Python operator attribution and GPU
   * allocation stacks are excluded. Filesystem errors propagate to the caller.
   */
  async exportProfile(profileId: string, path: string): Promise<void> {
    const artifact = await this.inner.profileArtifact(profileId);
    await writeFile(path, artifact, "utf8");
  }

  private lastProgress: JobProgress | null = null;

  private enrichProgress(progress: Record<string, unknown>): JobProgress {
    const enriched = withProgressEta(
      this.lastProgress,
      progress as JobProgress,
    );
    this.lastProgress = enriched;
    return enriched;
  }

  /**
   * Every field the handle currently knows, one per line, with the JSON
   * payloads indented -- a refresh job's spec and result are the point of
   * printing it.
   */
  toString(): string {
    if (this.state === null) {
      const known = this.id === null ? "" : `id=${JSON.stringify(this.id)}, `;
      return `Job(${known}not refreshed)`;
    }
    const fields: string[] = [];
    if (this.id !== null) {
      fields.push(`id=${JSON.stringify(this.id)}`);
    }
    fields.push(`state=${JSON.stringify(this.state)}`);
    if (this.jobType !== null) {
      fields.push(`jobType=${JSON.stringify(this.jobType)}`);
    }
    if (this.creationMs !== null) {
      fields.push(`creationMs=${this.creationMs}`);
    }
    for (const [name, value] of [
      ["spec", this.spec],
      ["result", this.result],
    ] as const) {
      if (value !== null) {
        fields.push(`${name}=${indentJson(value)}`);
      }
    }
    if (this.failure !== null) {
      fields.push(`failure=${indentJson(this.failure)}`);
    }
    return `Job(${fields.map((field) => `\n${REPR_INDENT}${field},`).join("")}\n)`;
  }

  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return this.toString();
  }
}

const REPR_INDENT = "    ";

const ETA_MAX_SAMPLE_INTERVAL_MILLIS = 10 * 60 * 1_000;

function withProgressEta(
  previous: JobProgress | null,
  current: JobProgress,
): JobProgress {
  const snapshot = { ...current };
  const estimate = progressEta(previous, current);
  if (estimate !== null) {
    snapshot.estimated_remaining_time_millis = estimate;
  }
  return snapshot;
}

function progressEta(
  previous: JobProgress | null,
  current: JobProgress,
): number | null {
  if (
    previous === null ||
    (current.state !== "running" && current.state !== "finished")
  ) {
    return null;
  }
  const remaining = integerValue(current.rows_remaining);
  if (current.state === "finished") {
    return remaining === 0 ? 0 : null;
  }
  if (
    current.paused === true ||
    previous.paused === true ||
    isTransitionalPhase(current.phase) ||
    isTransitionalPhase(previous.phase)
  ) {
    return null;
  }
  const epoch = integerValue(current.execution_epoch);
  const previousEpoch = integerValue(previous.execution_epoch);
  if (epoch === null || previousEpoch !== epoch) {
    return null;
  }
  const sampleAt = integerValue(current.sample_at_millis);
  const previousAt = integerValue(previous.sample_at_millis);
  if (sampleAt === null || previousAt === null) {
    return null;
  }
  const elapsed = sampleAt - previousAt;
  if (
    elapsed <= 0 ||
    elapsed > ETA_MAX_SAMPLE_INTERVAL_MILLIS ||
    Date.now() - sampleAt > ETA_MAX_SAMPLE_INTERVAL_MILLIS
  ) {
    return null;
  }
  const planned = integerValue(current.rows_planned);
  const currentRemaining = integerValue(current.rows_remaining);
  const previousRemaining = integerValue(previous.rows_remaining);
  if (
    planned === null ||
    currentRemaining === null ||
    previousRemaining === null
  ) {
    return null;
  }
  if (currentRemaining === 0) {
    return 0;
  }
  if (planned !== previous.rows_planned) {
    return null;
  }
  if (current.fragments_planned !== previous.fragments_planned) {
    return null;
  }
  const currentComputed = integerValue(current.rows_computed);
  const previousComputed = integerValue(previous.rows_computed);
  if (currentComputed === null || previousComputed === null) {
    return null;
  }
  const currentAccounted =
    currentComputed + (integerValue(current.rows_skipped) ?? 0);
  const previousAccounted =
    previousComputed + (integerValue(previous.rows_skipped) ?? 0);
  const advanced = currentAccounted - previousAccounted;
  if (advanced <= 0 || currentRemaining > previousRemaining) {
    return null;
  }
  return Math.floor((currentRemaining * elapsed) / advanced);
}

function integerValue(value: unknown): number | null {
  return typeof value === "number" && Number.isInteger(value) ? value : null;
}

function isTransitionalPhase(phase: unknown): boolean {
  return (
    phase === "queued" ||
    phase === "starting" ||
    phase === "initializing" ||
    phase === "paused"
  );
}

// biome-ignore lint/suspicious/noExplicitAny: shape varies by job type
function indentJson(value: any): string {
  return JSON.stringify(value, null, 4).replace(/\n/g, `\n${REPR_INDENT}`);
}

// biome-ignore lint/suspicious/noExplicitAny: shape varies by job type
function parseJson(raw: string | null | undefined): any | null {
  return raw === null || raw === undefined ? null : JSON.parse(raw);
}

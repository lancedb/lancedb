// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { type RecordBatch, tableFromIPC } from "./arrow";
import { bindErrorTranslator, materializeLanceError } from "./errors";
import type { NativeQueryResult } from "./native";

export interface TotalHits {
  readonly value: bigint;
  readonly relation: "eq" | "gte";
}

export interface QueryMetadata {
  readonly totalHits?: TotalHits;
}

export class MetadataPendingError extends Error {}
export class MetadataCancelledError extends Error {}

/** @hidden */
export function normalizeTrackTotalHits(
  value: boolean | number | bigint = false,
): [boolean, bigint?] {
  if (typeof value === "boolean") return [value];
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    value = BigInt(value);
  }
  if (
    typeof value !== "bigint" ||
    value <= 0n ||
    value > 0xffff_ffff_ffff_ffffn
  ) {
    throw new RangeError(
      "trackTotalHits must be a boolean, positive safe integer, or positive u64 bigint",
    );
  }
  return [true, value];
}

/** One execution with pull-driven batches and final metadata. */
export class QueryResult implements AsyncIterableIterator<RecordBatch> {
  private finalMetadata?: QueryMetadata;
  private failure?: Error;
  private reading = false;

  /** @hidden */
  constructor(private readonly native: NativeQueryResult) {
    bindErrorTranslator(native);
  }

  get batches(): AsyncIterableIterator<RecordBatch> {
    return this;
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<RecordBatch> {
    return this;
  }

  async next(): Promise<IteratorResult<RecordBatch>> {
    if (this.failure) throw this.failure;
    if (this.finalMetadata) return { done: true, value: undefined };
    if (this.reading) throw new Error("A batch read is already in progress");
    this.reading = true;
    try {
      const buffer = await this.native.nextBatch();
      if (this.failure) throw this.failure;
      if (buffer) {
        const { batches } = tableFromIPC(buffer);
        if (batches.length !== 1) throw new Error("Expected one Arrow batch");
        return { done: false, value: batches[0] };
      }
      const hits = this.native.totalHits();
      if (hits && hits.relation !== "eq" && hits.relation !== "gte") {
        throw new Error("Unknown total_hits relation");
      }
      this.finalMetadata = hits
        ? {
            totalHits: {
              value: hits.value,
              relation: hits.relation as "eq" | "gte",
            },
          }
        : {};
      return { done: true, value: undefined };
    } catch (error) {
      const failure = materializeLanceError(error);
      this.failure ??=
        failure instanceof Error ? failure : new Error(String(failure));
      await this.native.close();
      throw this.failure;
    } finally {
      this.reading = false;
    }
  }

  /** Access the successful terminal metadata without polling the stream. */
  metadata(): QueryMetadata {
    if (this.failure) throw this.failure;
    if (!this.finalMetadata)
      throw new MetadataPendingError("Query metadata is pending until EOF");
    return this.finalMetadata;
  }

  async finish(): Promise<QueryMetadata> {
    while (!(await this.next()).done) {
      // Discard each remaining batch.
    }
    return this.metadata();
  }

  async close(): Promise<void> {
    if (!this.finalMetadata && !this.failure) {
      this.failure = new MetadataCancelledError(
        "Query result was closed before EOF",
      );
    }
    await this.native.close();
  }

  async return(): Promise<IteratorResult<RecordBatch>> {
    await this.close();
    return { done: true, value: undefined };
  }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  isArrayBuffer,
  isSharedArrayBuffer,
  isUint8Array,
} from "node:util/types";
import {
  DataType,
  Field,
  LargeBinary,
  Struct,
  Uint64,
  Utf8,
} from "apache-arrow";
import { bindErrorTranslator } from "./errors";
import { BlobFile as NativeBlobFile } from "./native";

const BLOB_V2_EXTENSION_NAME = "lance.blob.v2";

const INLINE_SIZE_THRESHOLD_KEY = "lance-encoding:blob-inline-size-threshold";
const DEDICATED_SIZE_THRESHOLD_KEY =
  "lance-encoding:blob-dedicated-size-threshold";
const PACK_FILE_SIZE_THRESHOLD_KEY =
  "lance-encoding:blob-pack-file-size-threshold";

/**
 * Bytes accepted for a blob value. `ArrayBuffer` is wrapped without copying.
 * `Blob` and `File` are read with `arrayBuffer()`, which only the async write
 * paths ({@link Connection.createTable}, {@link Table.add},
 * {@link Table.mergeInsert}) can do.
 */
export type BlobData = Buffer | Uint8Array | ArrayBuffer | Blob;

/** A URI accepted for a blob value. A `URL` is stored as its `href`. */
export type BlobUri = string | URL;

/**
 * A value accepted for a `lance.blob.v2` column (see {@link blob}).
 *
 * Either inline bytes, a URI pointing at external bytes, or a struct that sets
 * exactly one of `data` or `uri`. `null` and `undefined` write a null blob.
 * External byte ranges require both
 * `position` (non-negative) and `size` (positive). Use safe integer numbers or
 * `bigint` values for these unsigned 64-bit byte counts.
 *
 * @example
 * ```ts
 * import { pathToFileURL } from "node:url";
 * import type { BlobInput } from "@lancedb/lancedb";
 *
 * const rows: { id: bigint; image: BlobInput }[] = [
 *   { id: 1n, image: await (await fetch(url)).arrayBuffer() },
 *   { id: 2n, image: pathToFileURL("/data/cat.png") },
 *   { id: 3n, image: { data: new Blob(["hello"]) } },
 * ];
 * await table.add(rows);
 * ```
 */
export type BlobInput =
  | BlobData
  | BlobUri
  | { data: BlobData; uri?: null; position?: null; size?: null }
  | { data?: null; uri: BlobUri; position?: null; size?: null }
  | {
      data?: null;
      uri: BlobUri;
      position: number | bigint;
      size: number | bigint;
    }
  | null
  | undefined;

/** A blob value normalized to the columns of the blob struct. */
export type BlobValue = {
  data: Buffer | Uint8Array | null;
  uri: string | null;
  position?: bigint;
  size?: bigint;
};

export type BlobOptions = {
  /** Defaults to true. */
  nullable?: boolean;
  /**
   * Max payload bytes kept inline in the data file. Zero is allowed. Must be a
   * safe integer.
   */
  inlineSizeThreshold?: number;
  /**
   * Max payload bytes stored in a packed sidecar before a dedicated file. Must
   * be a positive safe integer.
   */
  dedicatedSizeThreshold?: number;
  /**
   * Max bytes in one packed sidecar before starting another. Must be a positive
   * safe integer.
   */
  packFileSizeThreshold?: number;
};

/**
 * Declares a `lance.blob.v2` column.
 * Uses nullable `data`, `uri`, `position`, and `size` fields for inline bytes,
 * whole external files, and external byte ranges. Set both `position` and
 * positive `size` for a range, or omit both for a whole file.
 *
 * Existing two-field columns remain writable. Appends and merge inserts fill
 * missing range fields with nulls for four-field targets and drop all-null
 * range fields for two-field targets. Non-null ranges require a four-field
 * target. Overwrite with Arrow input replaces the table's schema; row objects
 * are converted using the current table schema.
 *
 * Query results are descriptors, not payload bytes. Use {@link Table.fetchBlobs}
 * or {@link Table.fetchBlobFiles} to read bytes.
 * Blobs inside lists can be written and queried as descriptors, but cannot
 * currently be fetched because a row ID does not identify a list element.
 *
 * @throws If `options.nullable` is set to a non-boolean value.
 *
 * @example
 * ```ts
 * import { readFile } from "node:fs/promises";
 * import { Field, Int64, Schema } from "apache-arrow";
 * import { blob, connect } from "@lancedb/lancedb";
 *
 * const db = await connect("./data");
 * const video = await readFile("clip.mp4");
 * const table = await db.createTable(
 *   "videos",
 *   [{ id: 1n, video }],
 *   {
 *     schema: new Schema([
 *       new Field("id", new Int64()),
 *       blob("video"),
 *     ]),
 *   },
 * );
 *
 * const rows = await table.query().select(["id"]).withRowId().toArray();
 * const rowIds = rows.map((row) => row._rowid as bigint);
 * const bytes = await table.fetchBlobs("video", rowIds);
 *
 * const [handle] = await table.fetchBlobFiles("video", rowIds);
 * const size = handle!.size();
 * const header = await handle!.readRange(0n, size < 65536n ? size : 65536n);
 * ```
 */
export function blob(name: string, options: BlobOptions = {}): Field {
  if (options.nullable !== undefined && typeof options.nullable !== "boolean") {
    throw new TypeError("nullable must be a boolean");
  }
  const metadata = new Map<string, string>([
    ["ARROW:extension:name", BLOB_V2_EXTENSION_NAME],
  ]);
  setThreshold(
    metadata,
    INLINE_SIZE_THRESHOLD_KEY,
    "inlineSizeThreshold",
    options.inlineSizeThreshold,
    0,
  );
  setThreshold(
    metadata,
    DEDICATED_SIZE_THRESHOLD_KEY,
    "dedicatedSizeThreshold",
    options.dedicatedSizeThreshold,
    1,
  );
  setThreshold(
    metadata,
    PACK_FILE_SIZE_THRESHOLD_KEY,
    "packFileSizeThreshold",
    options.packFileSizeThreshold,
    1,
  );
  return new Field(
    name,
    new Struct([
      new Field("data", new LargeBinary(), true),
      new Field("uri", new Utf8(), true),
      new Field("position", new Uint64(), true),
      new Field("size", new Uint64(), true),
    ]),
    options.nullable ?? true,
    metadata,
  );
}

/**
 * Checks for the `lance.blob.v2` extension marker. Does not validate the
 * field's storage type.
 */
export function isBlobField(field: Field): boolean {
  return field.metadata?.get("ARROW:extension:name") === BLOB_V2_EXTENSION_NAME;
}

/** @ignore */
export function isBlobDescriptorField(field: Field): boolean {
  // Native descriptor scans replace the logical extension metadata. Require
  // both the encoding marker and the v2 layout to exclude v1 and plain structs.
  if (
    field.metadata?.get("lance-encoding:blob") !== "true" ||
    !DataType.isStruct(field.type)
  ) {
    return false;
  }
  const children = field.type.children;
  const integers = [
    ["kind", 8],
    ["position", 64],
    ["size", 64],
    ["blob_id", 32],
  ] as const;
  return (
    children.length === 5 &&
    integers.every(([name, width], index) => {
      const child = children[index];
      return (
        child.name === name &&
        DataType.isInt(child.type) &&
        !child.type.isSigned &&
        child.type.bitWidth === width
      );
    }) &&
    children[4].name === "blob_uri" &&
    DataType.isUtf8(children[4].type)
  );
}

/**
 * A lazy handle to blob bytes. Create one with {@link Table.fetchBlobFiles} or
 * {@link Table.takeBlobFiles}.
 *
 * @hideconstructor
 */
export class BlobFile {
  private readonly inner: NativeBlobFile;

  private constructor(inner: NativeBlobFile) {
    if (!(inner instanceof NativeBlobFile)) {
      throw new Error("BlobFile handles come from Table.fetchBlobFiles");
    }
    this.inner = bindErrorTranslator(inner);
  }

  /** @ignore */
  static fromNative(inner: NativeBlobFile): BlobFile {
    return new BlobFile(inner);
  }

  /** Returns the blob size in bytes. */
  size(): bigint {
    return this.inner.size();
  }

  /**
   * Reads from the cursor and advances the cursor.
   *
   * Reads to the end when `maxBytes` is omitted, or at most `maxBytes` bytes
   * otherwise. Returns an empty buffer at the end of the blob.
   * {@link BlobFile.readRange} does not move the cursor.
   */
  read(maxBytes?: bigint, options?: BlobReadOptions): Promise<Buffer> {
    return runWithSignal(options?.signal, (signal) =>
      this.inner.read(maxBytes, signal),
    );
  }

  /**
   * Reads the half-open byte range `[start, end)`.
   *
   * Fails when `end` is past the blob size. Does not move the cursor.
   */
  readRange(
    start: bigint,
    end: bigint,
    options?: BlobReadOptions,
  ): Promise<Buffer> {
    return runWithSignal(options?.signal, (signal) =>
      this.inner.readRange(start, end, signal),
    );
  }

  /**
   * Reads several half-open byte ranges. Returns one buffer per range, in
   * the order given.
   *
   * Fails when any `end` is past the blob size. Does not move the cursor.
   */
  readRanges(
    ranges: BlobRange[],
    options?: BlobReadOptions,
  ): Promise<Buffer[]> {
    return runWithSignal(options?.signal, (signal) =>
      this.inner.readRanges(ranges, signal),
    );
  }

  /** Moves the cursor to `position`, in bytes from the start of the blob. */
  seek(position: bigint): Promise<void> {
    return this.inner.seek(position);
  }

  /** Returns the cursor position in bytes. */
  tell(): Promise<bigint> {
    return this.inner.tell();
  }

  /**
   * Releases the handle. Reads after `close()` fail. Calling it again does
   * nothing.
   */
  close(): Promise<void> {
    return this.inner.close();
  }

  /** Returns true after {@link BlobFile.close}. */
  isClosed(): boolean {
    return this.inner.isClosed();
  }
}

/**
 * A source-bearing Blob V2 descriptor returned by the SQL `blob_descriptor`
 * function. Field names match the descriptor object/Arrow struct shape.
 */
export interface BlobDescriptorSource {
  uri: string;
  version: bigint | number;
  // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
  committed_at_micros: bigint | number;
  branch?: string | null;
  column: string;
  // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
  row_reference: bigint | number;
  // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
  row_is_address: boolean;
}

/**
 * A source-bearing Blob V2 descriptor accepted by {@link Table.openBlobFile}.
 * Query results expose these fields as an Arrow struct. The source pins the
 * table version, branch, column and row identity used to open the handle.
 */
export interface BlobDescriptor {
  kind: number;
  position: bigint | number;
  size: bigint | number;
  // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
  blob_id: number;
  // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
  blob_uri: string;
  source: BlobDescriptorSource;
}

const UINT8_MAX = 255;
const UINT32_MAX = 0xffff_ffff;
const UINT64_MAX = 0xffff_ffff_ffff_ffffn;

function descriptorUint(value: unknown, field: string, max: number): number {
  if (
    typeof value !== "number" ||
    !Number.isInteger(value) ||
    value < 0 ||
    value > max
  ) {
    throw new TypeError(
      `blob descriptor ${field} must be an integer between 0 and ${max}`,
    );
  }
  return value === 0 ? 0 : value;
}

function descriptorBigInt(value: bigint | number, field: string): bigint {
  if (typeof value === "bigint") {
    if (value < 0n) {
      throw new TypeError(`blob descriptor ${field} cannot be negative`);
    }
    if (value > UINT64_MAX) {
      throw new TypeError(`blob descriptor ${field} cannot exceed uint64 max`);
    }
    return value;
  }
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(
      `blob descriptor ${field} must be a non-negative safe integer or bigint`,
    );
  }
  return BigInt(value);
}

function descriptorString(value: unknown, field: string): string {
  if (typeof value !== "string") {
    throw new TypeError(`blob descriptor ${field} must be a string`);
  }
  return value;
}

function descriptorBoolean(value: unknown, field: string): boolean {
  if (typeof value !== "boolean") {
    throw new TypeError(`blob descriptor ${field} must be a boolean`);
  }
  return value;
}

/** @ignore */
export function toNativeBlobDescriptor(descriptor: BlobDescriptor) {
  if (
    descriptor == null ||
    typeof descriptor !== "object" ||
    Array.isArray(descriptor)
  ) {
    throw new TypeError("blob descriptor must be an object");
  }
  const kind = descriptor.kind;
  const position = descriptor.position;
  const size = descriptor.size;
  const blobId = descriptor.blob_id;
  const blobUri = descriptor.blob_uri;
  const source = descriptor.source;
  const sourceFields =
    source != null && typeof source === "object" && !Array.isArray(source)
      ? {
          uri: source.uri,
          version: source.version,
          committedAtMicros: source.committed_at_micros,
          branch: source.branch,
          column: source.column,
          rowReference: source.row_reference,
          rowIsAddress: source.row_is_address,
        }
      : null;

  const validatedKind = descriptorUint(kind, "kind", UINT8_MAX);
  const validatedPosition = descriptorBigInt(position, "position");
  const validatedSize = descriptorBigInt(size, "size");
  const validatedBlobId = descriptorUint(blobId, "blob_id", UINT32_MAX);
  const validatedBlobUri = descriptorString(blobUri, "blob_uri");
  if (sourceFields === null) {
    throw new TypeError("blob descriptor source must be an object");
  }

  return {
    kind: validatedKind,
    position: validatedPosition,
    size: validatedSize,
    blobId: validatedBlobId,
    blobUri: validatedBlobUri,
    source: {
      uri: descriptorString(sourceFields.uri, "source.uri"),
      version: descriptorBigInt(sourceFields.version, "source.version"),
      committedAtMicros: descriptorBigInt(
        sourceFields.committedAtMicros,
        "source.committed_at_micros",
      ),
      branch:
        sourceFields.branch == null
          ? undefined
          : descriptorString(sourceFields.branch, "source.branch"),
      column: descriptorString(sourceFields.column, "source.column"),
      rowReference: descriptorBigInt(
        sourceFields.rowReference,
        "source.row_reference",
      ),
      rowIsAddress: descriptorBoolean(
        sourceFields.rowIsAddress,
        "source.row_is_address",
      ),
    },
  };
}

/** Options for blob reads. */
export type BlobReadOptions = {
  /**
   * Cancels the read. The call rejects with `signal.reason`, and the native
   * read stops, including in-flight requests to a LanceDB Enterprise table.
   */
  signal?: AbortSignal;
};

/** @ignore */
export async function runWithSignal<T>(
  signal: AbortSignal | undefined,
  run: (signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  if (signal === undefined) {
    return run(undefined);
  }
  signal.throwIfAborted();
  // napi-rs replaces `onabort` on the signal it receives, so pass a private
  // signal and forward the caller's abort to it.
  const controller = new AbortController();
  const onAbort = () => controller.abort();
  signal.addEventListener("abort", onAbort, { once: true });
  try {
    return await run(controller.signal);
  } catch (err) {
    if (signal.aborted) {
      throw signal.reason;
    }
    throw err;
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

/** One row-specific range for {@link Table.fetchBlobRanges}. */
export type BlobRangeRequest = {
  /** A row ID from a query with row IDs enabled. */
  rowId: bigint | number;
  /** Byte offset from the beginning of the logical blob, as a uint64. */
  offset: bigint;
  /** Number of bytes to read, as a uint64. Zero returns an empty non-null value. */
  length: bigint;
};

/** A half-open byte range `[start, end)` for {@link BlobFile.readRanges}. */
export type BlobRange = {
  start: bigint;
  end: bigint;
};

/**
 * Rewrites `ArrayBuffer` and cross-realm `Uint8Array` into byte views that
 * Arrow can serialize, and `URL` into URI strings. It keeps the input shape. Other
 * values are returned unchanged and validated later by {@link coerceBlobValue}.
 *
 * Throws on `Blob` / `File`, which must be read into bytes first.
 */
export function normalizeBlobInput(value: unknown): unknown {
  if (blobToRead(value) !== undefined) {
    throw new Error(
      "Blob and File values must be read asynchronously. Pass them to " +
        "createTable, add, or mergeInsert, or convert them with " +
        "`new Uint8Array(await value.arrayBuffer())`",
    );
  }
  const bytes = normalizedBlobBytes(value);
  if (bytes !== undefined) {
    return bytes;
  }
  if (value instanceof URL) {
    return value.href;
  }
  if (isBlobStruct(value)) {
    // Read `data` and `uri` explicitly: spreading a class instance would drop
    // fields defined as getters on its prototype.
    const out: Record<string, unknown> = {
      ...value,
      data: value.data,
      uri: value.uri,
      position: value.position,
      size: value.size,
    };
    let changed = false;
    const bytes = normalizedBlobBytes(out.data);
    if (bytes !== undefined) {
      out.data = bytes;
      changed = true;
    }
    if (value.uri instanceof URL) {
      out.uri = value.uri.href;
      changed = true;
    }
    return changed ? out : value;
  }
  return value;
}

/**
 * Returns the `Blob` / `File` a blob value needs read, either the value itself
 * or its `data` field, or `undefined` when there is nothing to read.
 */
export function blobToRead(value: unknown): Blob | undefined {
  if (isBlobLike(value)) {
    return value;
  }
  if (isBlobStruct(value) && isBlobLike(value.data)) {
    return value.data;
  }
  return undefined;
}

/**
 * Replaces the `Blob` that {@link blobToRead} found in `value` with `bytes`,
 * keeping the value's shape.
 */
export function withBlobBytes(value: unknown, bytes: Uint8Array): unknown {
  if (isBlobLike(value)) {
    return bytes;
  }
  const record = value as Record<string, unknown>;
  return {
    ...record,
    uri: record.uri,
    position: record.position,
    size: record.size,
    data: bytes,
  };
}

export function coerceBlobValue(
  input: unknown,
  field?: Field,
): BlobValue | null {
  const value = normalizeBlobInput(input);
  if (value == null) {
    return null;
  }
  if (isUint8Array(value)) {
    return { data: value, uri: null };
  }
  if (ArrayBuffer.isView(value)) {
    throw new Error(
      "Blob data must be Buffer, Uint8Array, ArrayBuffer, or Blob",
    );
  }
  if (typeof value === "string") {
    if (value === "") {
      throw new Error("Blob uri cannot be empty");
    }
    return { data: null, uri: value };
  }
  if (isBlobStruct(value)) {
    const record = value;
    if (!("data" in record) && !("uri" in record)) {
      throw new Error(
        "Blob struct values must include a 'data' or 'uri' field",
      );
    }
    const unknownKeys = Object.keys(record).filter(
      (key) => !["data", "uri", "position", "size"].includes(key),
    );
    if (unknownKeys.length > 0) {
      throw new Error(
        `Blob struct values only support 'data', 'uri', 'position', and 'size', got ${unknownKeys
          .map((key) => `'${key}'`)
          .join(", ")}`,
      );
    }
    const uri = record.uri;
    if (uri === "") {
      throw new Error("Blob uri cannot be empty");
    }
    if (uri != null && typeof uri !== "string") {
      throw new Error(
        `Blob uri must be a string, URL, or null, got ${typeof uri}`,
      );
    }
    const data = record.data;
    if (data != null && !isUint8Array(data)) {
      throw new Error(
        "Blob data must be Buffer, Uint8Array, ArrayBuffer, Blob, or null",
      );
    }
    const bytes = (data as Buffer | Uint8Array | null | undefined) ?? null;
    const uriValue = uri ?? null;
    if ((bytes == null) === (uriValue == null)) {
      throw new Error(
        "Blob struct values must set exactly one of 'data' or 'uri'",
      );
    }
    const hasPosition = record.position != null;
    const hasSize = record.size != null;
    if (hasPosition !== hasSize) {
      throw new Error(
        "External blob must set both position and size, or neither",
      );
    }
    if (hasPosition) {
      if (uriValue == null) {
        throw new Error("External blob byte ranges require a uri");
      }
      const position = blobRangeInteger(record.position, "position", 0n);
      const size = blobRangeInteger(record.size, "size", 1n);
      if (position + size > 0xffffffffffffffffn) {
        throw new Error("External blob range overflows uint64");
      }
      if (
        field !== undefined &&
        (!(field.type instanceof Struct) ||
          ["position", "size"].some(
            (name) =>
              !field.type.children.some((child: Field) => child.name === name),
          ))
      ) {
        throw new Error(
          "Blob storage schema cannot store byte ranges. Use a four-field blob() schema to store position and size",
        );
      }
      return { data: null, uri: uriValue, position, size };
    }
    return { data: bytes, uri: uriValue };
  }
  throw new Error(
    "Blob column values must be Buffer, Uint8Array, ArrayBuffer, Blob, a URI string or URL, null, or { data?, uri?, position?, size? }",
  );
}

function blobRangeInteger(
  value: unknown,
  name: string,
  minimum: bigint,
): bigint {
  if (
    typeof value !== "bigint" &&
    (typeof value !== "number" || !Number.isSafeInteger(value))
  ) {
    throw new Error(`Blob ${name} must be a safe integer or bigint`);
  }
  const integer = BigInt(value);
  if (integer < minimum || integer > 0xffffffffffffffffn) {
    throw new Error(
      `Blob ${name} must be ${minimum === 0n ? "non-negative" : "positive"} and fit in uint64`,
    );
  }
  return integer;
}

function isBlobLike(value: unknown): value is Blob {
  return typeof Blob !== "undefined" && value instanceof Blob;
}

/**
 * Whether `value` is a `{ data?, uri? }` struct: any plain object, or any
 * other object with a `data` or `uri` field (such as a class instance), apart
 * from the binary, `Blob`, and `URL` values that are blob inputs themselves.
 */
function isBlobStruct(value: unknown): value is Record<string, unknown> {
  if (
    typeof value !== "object" ||
    value === null ||
    Array.isArray(value) ||
    ArrayBuffer.isView(value) ||
    isArrayBuffer(value) ||
    isSharedArrayBuffer(value) ||
    isBlobLike(value) ||
    value instanceof URL
  ) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return (
    prototype === Object.prototype ||
    prototype === null ||
    "data" in value ||
    "uri" in value
  );
}

function normalizedBlobBytes(value: unknown): Uint8Array | undefined {
  if (isArrayBuffer(value)) {
    return new Uint8Array(value);
  }
  if (
    !(value instanceof Uint8Array) &&
    !Buffer.isBuffer(value) &&
    isUint8Array(value)
  ) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
}

function setThreshold(
  metadata: Map<string, string>,
  key: string,
  optionName: string,
  value: number | undefined,
  minimum: number,
): void {
  if (value === undefined) {
    return;
  }
  if (!Number.isSafeInteger(value)) {
    throw new Error(`${optionName} must be a safe integer`);
  }
  if (value < minimum) {
    throw new Error(
      minimum <= 0
        ? `${optionName} must be non-negative`
        : `${optionName} must be positive`,
    );
  }
  metadata.set(key, String(value));
}

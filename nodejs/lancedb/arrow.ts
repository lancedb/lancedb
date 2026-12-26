// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { types as utilTypes } from "node:util";

import {
  Data as ArrowData,
  Table as ArrowTable,
  Binary,
  Bool,
  BufferType,
  DataType,
  DateUnit,
  Date_,
  Decimal,
  Dictionary,
  Duration,
  Field,
  FixedSizeBinary,
  FixedSizeList,
  Float,
  Float32,
  Float64,
  Int,
  Interval,
  LargeBinary,
  LargeUtf8,
  List,
  Map_,
  Null,
  Precision,
  RecordBatch,
  RecordBatchFileReader,
  RecordBatchFileWriter,
  RecordBatchStreamWriter,
  type RecordBatchWriter,
  Schema,
  Struct,
  Time,
  TimeUnit,
  Timestamp,
  Type,
  Union,
  Utf8,
  Vector,
  makeVector as arrowMakeVector,
  util as arrowUtil,
  vectorFromArray as badVectorFromArray,
  makeBuilder,
  makeData,
  tableFromIPC,
} from "apache-arrow";
import { Buffers } from "apache-arrow/data";
import {
  BINARY_VIEW_TYPE_ID,
  isArrowVector,
  isBytesType,
  isLargeList,
  typedArrayToArrowType,
} from "./arrow_type";
import {
  blobToRead,
  coerceBlobValue,
  isBlobField,
  withBlobBytes,
} from "./blob";
import { type TableEmbeddingFunctionCache } from "./embedding/cache";
import { type EmbeddingFunction } from "./embedding/embedding_function";
import {
  EmbeddingFunctionConfig,
  getRegistry,
  parseEmbeddingMetadata,
} from "./embedding/registry";
import { castEmbeddingColumn, validateArrowExtensionSchemas } from "./native";
import {
  sanitizeField,
  sanitizeMetadata,
  sanitizeSchema,
  sanitizeTable,
  sanitizeType,
} from "./sanitize";
import {
  arrayItemType,
  createRecordSnapshot,
  defineOwnDataProperty,
  inferSchema,
  isCrossRealmObjectPrototype,
  isPlainRecord,
  isStringKeyedMap,
  isUntouchedBuiltinValue,
  isUntouchedCrossRealmBuiltin,
  recordChildType,
  unwrapDictionary,
} from "./schema";

export * from "apache-arrow";
export type { Data as ArrowData } from "apache-arrow";
export type SchemaLike =
  | Schema
  | {
      fields: FieldLike[];
      metadata: Map<string, string>;
      get names(): unknown[];
    };
export type FieldLike =
  | Field
  | {
      type: string | DataTypeLike;
      name: string;
      nullable: boolean;
      metadata?: Map<string, string>;
    };
/**
 * A `DataType` from any copy or version of apache-arrow.
 *
 * Arrow 21 brands its classes with `unique symbol` properties, so a type
 * object from a second copy of the library no longer satisfies the `DataType`
 * type of this one even though it is structurally identical. Inputs that only
 * need to be sanitized accept this looser shape instead.
 */
export type DataTypeLike = DataType | { readonly typeId: number };

/**
 * Create an Arrow field backed by LanceDB's JSON extension type.
 *
 * @param name - The field name.
 * @param nullable - Whether the field accepts null values.
 * @example
 * ```ts
 * import { connect, makeJsonField } from "@lancedb/lancedb";
 * import { Schema } from "apache-arrow";
 *
 * const schema = new Schema([makeJsonField("metadata")]);
 * const db = await connect("/path/to/database");
 * await db.createTable("items", [{ metadata: '{"source":"api"}' }], { schema });
 * ```
 */
export function makeJsonField(name: string, nullable = true): Field {
  return new Field(
    name,
    new Utf8(),
    nullable,
    new Map([["ARROW:extension:name", "arrow.json"]]),
  );
}

export type DataLike =
  | import("apache-arrow").Data
  | {
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
      type: any;
      length: number;
      offset: number;
      stride: number;
      nullable: boolean;
      children: DataLike[];
      dictionary?: { data: readonly DataLike[] };
      get nullCount(): number;
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
      values: Buffers<any>[BufferType.DATA];
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
      typeIds: Buffers<any>[BufferType.TYPE];
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
      nullBitmap: Buffers<any>[BufferType.VALIDITY];
      // biome-ignore lint/suspicious/noExplicitAny: <explanation>
      valueOffsets: Buffers<any>[BufferType.OFFSET];
    };

export type RecordBatchLike =
  | RecordBatch
  | {
      schema: SchemaLike;
      data: DataLike;
    };

export type TableLike =
  | ArrowTable
  | { schema: SchemaLike; batches: RecordBatchLike[] };

/** A query vector or a promise that resolves to one, including native Float16Array views. */
export type IntoVector =
  | Float32Array
  | Float64Array
  | Uint8Array
  | (ArrayBufferView &
      ArrayLike<number> & { readonly [Symbol.toStringTag]: "Float16Array" })
  | number[]
  | Promise<
      | Float32Array
      | Float64Array
      | Uint8Array
      | (ArrayBufferView &
          ArrayLike<number> & { readonly [Symbol.toStringTag]: "Float16Array" })
      | number[]
    >;

export type MultiVector = IntoVector[];

export function isMultiVector(value: unknown): value is MultiVector {
  return Array.isArray(value) && isIntoVector(value[0]);
}

function typedArrayTag(value: unknown): string | undefined {
  return TYPED_ARRAY_TAG.call(value) as string | undefined;
}

export function isIntoVector(value: unknown): value is IntoVector {
  const tag = typedArrayTag(value);
  return (
    tag === "Float32Array" ||
    tag === "Float64Array" ||
    tag === "Uint8Array" ||
    tag === "Float16Array" ||
    utilTypes.isPromise(value) ||
    (Array.isArray(value) &&
      (value.length === 0 || typeof value[0] === "number"))
  );
}

/**
 * Turn a multivector row, or a batch that starts with an Arrow vector, into
 * arrays of numbers. Queries return both as Arrow vectors. Other values are
 * returned as they are, including a multivector row with only nulls.
 */
export function unpackQueryVectors(
  value: IntoVector | MultiVector,
): IntoVector | MultiVector {
  const isBatch = Array.isArray(value) && isArrowVector(value[0]);
  if (!isBatch && !isMultivectorRow(value)) {
    return value;
  }
  // Iterate instead of reading the buffers, so that nulls stay null.
  return Array.from(value as Iterable<IntoVector>, (item) =>
    isArrowVector(item) ? (Array.from(item) as number[]) : item,
  );
}

/** Whether the first item that is not null is a vector. */
function isMultivectorRow(value: unknown): boolean {
  if (isArrowVector(value)) {
    for (const item of value) {
      if (item !== null) {
        return isArrowVector(item);
      }
    }
  }
  return false;
}

/**
 * Extract the underlying byte buffer and data type from a typed array
 * for passing to the Rust NAPI layer without precision loss.
 */
export function extractVectorBuffer(
  vector: Exclude<Awaited<IntoVector>, number[]>,
): { data: Uint8Array; dtype: string } | null {
  const tag = typedArrayTag(vector);
  if (tag === "Float16Array") {
    return {
      data: new Uint8Array(vector.buffer, vector.byteOffset, vector.byteLength),
      dtype: "float16",
    };
  }
  if (tag === "Float64Array") {
    return {
      data: new Uint8Array(vector.buffer, vector.byteOffset, vector.byteLength),
      dtype: "float64",
    };
  }
  if (tag === "Uint8Array") {
    return {
      data:
        vector instanceof Uint8Array
          ? vector
          : new Uint8Array(vector.buffer, vector.byteOffset, vector.byteLength),
      dtype: "uint8",
    };
  }
  return null;
}

export function isArrowTable(value: object): value is TableLike {
  if (value instanceof ArrowTable) return true;
  return "schema" in value && "batches" in value;
}

export function isNull(value: unknown): value is Null {
  return value instanceof Null || DataType.isNull(value);
}
export function isInt(value: unknown): value is Int {
  return value instanceof Int || DataType.isInt(value);
}
export function isFloat(value: unknown): value is Float {
  return value instanceof Float || DataType.isFloat(value);
}
export function isBinary(value: unknown): value is Binary {
  return value instanceof Binary || DataType.isBinary(value);
}
export function isLargeBinary(value: unknown): value is LargeBinary {
  return value instanceof LargeBinary || DataType.isLargeBinary(value);
}
export function isUtf8(value: unknown): value is Utf8 {
  return value instanceof Utf8 || DataType.isUtf8(value);
}
export function isLargeUtf8(value: unknown): value is LargeUtf8 {
  return value instanceof LargeUtf8 || DataType.isLargeUtf8(value);
}
export function isBool(value: unknown): value is Bool {
  return value instanceof Bool || DataType.isBool(value);
}
export function isDecimal(value: unknown): value is Decimal {
  return value instanceof Decimal || DataType.isDecimal(value);
}
export function isDate(value: unknown): value is Date_ {
  return value instanceof Date_ || DataType.isDate(value);
}
export function isTime(value: unknown): value is Time {
  return value instanceof Time || DataType.isTime(value);
}
export function isTimestamp(value: unknown): value is Timestamp {
  return value instanceof Timestamp || DataType.isTimestamp(value);
}
export function isInterval(value: unknown): value is Interval {
  return value instanceof Interval || DataType.isInterval(value);
}
export function isDuration(value: unknown): value is Duration {
  return value instanceof Duration || DataType.isDuration(value);
}
export function isList(value: unknown): value is List {
  return value instanceof List || DataType.isList(value);
}
export function isStruct(value: unknown): value is Struct {
  return value instanceof Struct || DataType.isStruct(value);
}
export function isUnion(value: unknown): value is Union {
  return value instanceof Union || DataType.isUnion(value);
}
export function isFixedSizeBinary(value: unknown): value is FixedSizeBinary {
  return value instanceof FixedSizeBinary || DataType.isFixedSizeBinary(value);
}

export function isFixedSizeList(value: unknown): value is FixedSizeList {
  return value instanceof FixedSizeList || DataType.isFixedSizeList(value);
}

/** Data type accepted by NodeJS SDK */
export type Data = Record<string, unknown>[] | TableLike;

/*
 * Options to control how a column should be converted to a vector array
 */
export class VectorColumnOptions {
  /** Vector column type. */
  type: Float = new Float32();

  constructor(values?: Partial<VectorColumnOptions>) {
    Object.assign(this, values);
  }
}

const isView = ArrayBuffer.isView;
const getOwnPropertyDescriptor = Object.getOwnPropertyDescriptor;
const getPrototypeOf = Object.getPrototypeOf;

const TYPED_ARRAY_PROTOTYPE: object = getPrototypeOf(Int8Array.prototype);
const TYPED_ARRAY_TAG = getOwnPropertyDescriptor(
  TYPED_ARRAY_PROTOTYPE,
  Symbol.toStringTag,
)!.get!;
const TYPED_ARRAY_LENGTH = getOwnPropertyDescriptor(
  TYPED_ARRAY_PROTOTYPE,
  "length",
)!.get!;
const TYPED_ARRAY_SET = getOwnPropertyDescriptor(TYPED_ARRAY_PROTOTYPE, "set")!
  .value as Float32Array["set"];
const TYPED_ARRAY_BUFFER = getOwnPropertyDescriptor(
  TYPED_ARRAY_PROTOTYPE,
  "buffer",
)!.get!;
const isSharedArrayBuffer = utilTypes.isSharedArrayBuffer;
// Iteration intrinsics for the defense-in-depth check (R13-2).
const ARRAY_PROTOTYPE: object = Array.prototype;
const ARRAY_ITERATOR = getOwnPropertyDescriptor(
  ARRAY_PROTOTYPE,
  Symbol.iterator,
)!.value;
const ARRAY_ITERATOR_PROTOTYPE: object = getPrototypeOf([][Symbol.iterator]());
const ARRAY_ITERATOR_NEXT = getOwnPropertyDescriptor(
  ARRAY_ITERATOR_PROTOTYPE,
  "next",
)!.value;

/** Arrow's BufferBuilder rounding (builder/buffer.js, identical in 15-21). */
const roundUpTo64Bytes = (bytes: number): number => {
  const minus1 = Math.ceil(bytes) - 1;
  return minus1 - (minus1 % 64) + 64 || 64;
};

/** Arrow's bitmap indices are int32: the fast path only runs below this bound (R13-3). @internal */
export const fitsBitmapIndexRange = (rows: number, dim: number): boolean =>
  rows * dim <= 2 ** 31 - 1;

/** Full-width byte arithmetic, never `>>` on the total (R13-3). @internal */
export function validityByteLayout(total: number): {
  fullBytes: number;
  tailBits: number;
  byteLength: number;
} {
  return {
    fullBytes: Math.floor(total / 8),
    tailBits: total % 8,
    byteLength: roundUpTo64Bytes(total / 8),
  };
}

/** Child validity, created at the first null element only (R12-3): all ones for `total` bits, as Arrow's child builder leaves them. */
function allValid(total: number): Uint8Array {
  const { fullBytes, tailBits, byteLength } = validityByteLayout(total);
  const bitmap = new Uint8Array(byteLength);
  bitmap.fill(0xff, 0, fullBytes);
  if (tailBits > 0) bitmap[fullBytes] = (1 << tailBits) - 1;
  return bitmap;
}

/**
 * True when the loaded Arrow runtime's FixedSizeList builder reads exactly
 * `stride` values per row (Arrow 20 and 21: a short row reads `undefined`, a
 * long row's extra values are ignored). Arrow 15-19 iterate each row's own
 * `length` and stay on Arrow's builder (R14-0). Probed once, on SDK-made data.
 * @internal
 */
let fixedStride: boolean | undefined;
export function isFixedStrideRuntime(): boolean {
  if (fixedStride === undefined) {
    const type = new FixedSizeList(2, new Field("item", new Float64(), true));
    const child = badVectorFromArray([[1], [2, 3, 4]], type).data[0]
      .children[0];
    fixedStride =
      child.length === 4 &&
      Number.isNaN(child.values[1]) &&
      child.values[3] === 3;
  }
  return fixedStride;
}

/** Defense in depth (R13-2): Arrow iterates the snapshot with for...of; route patched iteration to main. */
const intrinsicIteration = (): boolean =>
  getOwnPropertyDescriptor(ARRAY_PROTOTYPE, Symbol.iterator)?.value ===
    ARRAY_ITERATOR &&
  getOwnPropertyDescriptor(ARRAY_ITERATOR_PROTOTYPE, "next")?.value ===
    ARRAY_ITERATOR_NEXT;

/** Per-call state: re-entrant calls (a valueOf that converts another table) can't share it. */
interface ChildNulls {
  total: number;
  bitmap: Uint8Array | undefined;
  count: number;
}

/** Pass 1 (R14-0): only rows Arrow treats differently go to Arrow. No element reads, no allocation, no user code. */
function allRowsAreObjects(rows: unknown[]): boolean {
  for (let row = 0; row < rows.length; row++) {
    const value = rows[row];
    if (typeof value !== "object" || value === null) return false;
  }
  return true;
}

/** A typed array's tag without user code, or undefined; BigInt arrays excluded (their reads throw in the generic loop, as in Arrow). */
function numericTypedTag(value: object): string | undefined {
  if (!isView(value)) return undefined;
  const tag = TYPED_ARRAY_TAG.call(value) as string | undefined;
  return tag === "BigInt64Array" || tag === "BigUint64Array" ? undefined : tag;
}

/** Below this width, an index copy beats `set` per row (R14-2). */
const SET_MIN_DIM = 32;

/**
 * Pass 2, Float32 output. Fixed stride, matching Arrow 20/21's
 * FixedSizeListBuilder.setValue: for each row, read value[0..dim) in order and
 * convert each before the next read, whatever the row's current length.
 */
function fillFloat32(
  rows: unknown[],
  dim: number,
  out: Float32Array,
  nulls: ChildNulls,
): void {
  for (let row = 0; row < rows.length; row++) {
    const value = rows[row] as ArrayLike<unknown>;
    const offset = row * dim;
    if (numericTypedTag(value) !== undefined) {
      // Bulk copy only from a non-shared buffer: `set` reads the source length
      // again, and another thread can grow a shared one in between (R16-3).
      if (
        dim >= SET_MIN_DIM &&
        !isSharedArrayBuffer(TYPED_ARRAY_BUFFER.call(value)) &&
        TYPED_ARRAY_LENGTH.call(value) === dim
      ) {
        TYPED_ARRAY_SET.call(out, value as ArrayLike<number>, offset);
      } else {
        for (let j = 0; j < dim; j++) out[offset + j] = value[j] as number;
      }
      continue;
    }
    for (let j = 0; j < dim; j++) {
      const x: unknown = value[j];
      if (typeof x === "number") {
        out[offset + j] = x;
      } else if (x === null) {
        const p = offset + j;
        if (nulls.bitmap === undefined) {
          nulls.bitmap = allValid(nulls.total);
        }
        nulls.bitmap[p >> 3] &= ~(1 << (p & 7));
        nulls.count++;
      } else {
        out[offset + j] = +(x as number);
      }
    }
  }
}

/**
 * Pass 2, Float64 output. Identical to `fillFloat32` with `Float64Array` output.
 */
function fillFloat64(
  rows: unknown[],
  dim: number,
  out: Float64Array,
  nulls: ChildNulls,
): void {
  for (let row = 0; row < rows.length; row++) {
    const value = rows[row] as ArrayLike<unknown>;
    const offset = row * dim;
    if (numericTypedTag(value) !== undefined) {
      if (
        dim >= SET_MIN_DIM &&
        !isSharedArrayBuffer(TYPED_ARRAY_BUFFER.call(value)) &&
        TYPED_ARRAY_LENGTH.call(value) === dim
      ) {
        TYPED_ARRAY_SET.call(out, value as ArrayLike<number>, offset);
      } else {
        for (let j = 0; j < dim; j++) out[offset + j] = value[j] as number;
      }
      continue;
    }
    for (let j = 0; j < dim; j++) {
      const x: unknown = value[j];
      if (typeof x === "number") {
        out[offset + j] = x;
      } else if (x === null) {
        const p = offset + j;
        if (nulls.bitmap === undefined) {
          nulls.bitmap = allValid(nulls.total);
        }
        nulls.bitmap[p >> 3] &= ~(1 << (p & 7));
        nulls.count++;
      } else {
        out[offset + j] = +(x as number);
      }
    }
  }
}

/**
 * Returns what Arrow's `vectorFromArray(rows, type)` returns for the SDK-owned
 * snapshot `rows`, or undefined (nothing read) so the caller runs Arrow's
 * builder. Only for layouts trusted for this conversion (R16-1), on
 * fixed-stride runtimes (R14-0).
 */
function buildFloatFixedSizeList(
  rows: unknown[],
  type: FixedSizeList,
): Vector | undefined {
  if (
    !vectorFastPathEnabled ||
    !isFixedStrideRuntime() ||
    !intrinsicIteration()
  ) {
    return undefined;
  }
  const dim = type.listSize;
  const childType = type.children[0].type as Float;
  if (childType.precision === Precision.HALF) return undefined;
  if (
    dim <= 0 ||
    !fitsBitmapIndexRange(rows.length, dim) ||
    !allRowsAreObjects(rows)
  ) {
    return undefined;
  }

  const total = rows.length * dim;
  const outCtor =
    childType.precision === Precision.DOUBLE ? Float64Array : Float32Array;
  const out = new outCtor(
    roundUpTo64Bytes(total * outCtor.BYTES_PER_ELEMENT) /
      outCtor.BYTES_PER_ELEMENT,
  );
  const nulls: ChildNulls = { total, bitmap: undefined, count: 0 };
  if (out instanceof Float32Array) {
    fillFloat32(rows, dim, out, nulls);
  } else {
    fillFloat64(rows, dim, out, nulls);
  }
  const child = makeData({
    type: childType,
    length: total,
    nullCount: nulls.count,
    nullBitmap: nulls.bitmap,
    data: out,
  });
  return arrowMakeVector(
    makeData({ type, length: rows.length, nullCount: 0, child }),
  );
}

/** @internal Test-only: the parity suite's reference side runs the same converter with this off (R16-4). */
let vectorFastPathEnabled = true;
export function setVectorFastPathEnabled(enabled: boolean): void {
  vectorFastPathEnabled = enabled;
}

const isTrustedFloatVectorType = (type: DataType): boolean =>
  DataType.isFixedSizeList(type) &&
  DataType.isFloat(type.valueType) &&
  type.valueType.precision !== Precision.HALF;

const hasDefaultVectorColumns = new WeakMap<MakeArrowTableOptions, boolean>();

/** The number of values in a list value, or undefined if it has no length. */
function listValueLength(value: object): number | undefined {
  if (numericTypedTag(value) !== undefined) {
    return TYPED_ARRAY_LENGTH.call(value);
  }
  const length = (value as { length?: unknown }).length;
  return typeof length === "number" ? length : undefined;
}

/** True for a container type that holds a FixedSizeList at any depth. */
function holdsFixedSizeList(type: DataType): boolean {
  return (type.children ?? []).some(
    (child) => isFixedSizeList(child.type) || holdsFixedSizeList(child.type),
  );
}

/**
 * Throws if a value does not have the length its FixedSizeList type declares.
 * Arrow's builder cuts a longer value and pads a shorter one, which would
 * silently store a different vector.
 */
function checkFixedSizeListLengths(
  values: unknown[],
  listSize: number,
  column?: string,
  row?: number,
): void {
  for (const [index, value] of values.entries()) {
    if (typeof value !== "object" || value === null) continue;
    const length = listValueLength(value);
    if (length !== undefined && length !== listSize) {
      const name = column === undefined ? "" : ` for column '${column}'`;
      throw new Error(
        `Expected a vector of length ${listSize}${name} but found length ${length} at row ${row ?? index}`,
      );
    }
  }
}

/**
 * `checkFixedSizeListLengths` for FixedSizeLists nested inside lists, structs,
 * and maps.
 */
function checkNestedFixedSizeLists(
  value: unknown,
  type: DataType,
  column: string | undefined,
  row: number,
): void {
  if (typeof value !== "object" || value === null) return;
  if (isFixedSizeList(type)) {
    const length = listValueLength(value);
    if (length !== undefined && length !== type.listSize) {
      const name = column === undefined ? "" : ` for column '${column}'`;
      throw new Error(
        `Expected a vector of length ${type.listSize}${name} but found length ${length} at row ${row}`,
      );
    }
    if (!Array.isArray(value)) return;
    const child = type.children[0].type;
    for (const item of value) {
      checkNestedFixedSizeLists(item, child, column, row);
    }
  } else if (isList(type) || isLargeList(type)) {
    if (!Array.isArray(value)) return;
    const child = type.children[0].type;
    for (const item of value) {
      checkNestedFixedSizeLists(item, child, column, row);
    }
  } else if (DataType.isStruct(type)) {
    // Read each field the way Arrow's StructBuilder does: by position for an
    // array, with get() only for a plain Map (a Map subclass is read by
    // property, like any other object).
    for (const [index, child] of type.children.entries()) {
      const field = Array.isArray(value)
        ? value[index]
        : isPlainMap(value)
          ? value.get(child.name)
          : hasField(value, child.name)
            ? (value as Record<string, unknown>)[child.name]
            : undefined;
      checkNestedFixedSizeLists(field, child.type, column, row);
    }
  } else if (DataType.isMap(type)) {
    const [key, item] = type.children[0].type.children;
    const entries = utilTypes.isMap(value)
      ? Array.from(value)
      : Object.entries(value);
    for (const [k, v] of entries) {
      checkNestedFixedSizeLists(k, key.type, column, row);
      checkNestedFixedSizeLists(v, item.type, column, row);
    }
  }
}

/** True for a FixedSizeBinary type, or one that holds it at any depth. */
function holdsFixedSizeBinary(type: DataType): boolean {
  if (DataType.isDictionary(type)) return holdsFixedSizeBinary(type.dictionary);
  return (
    isFixedSizeBinary(type) ||
    (type.children ?? []).some((child) => holdsFixedSizeBinary(child.type))
  );
}

/**
 * Throws if a binary value does not have the byte width its FixedSizeBinary
 * type declares, also inside lists, structs, maps and dictionaries.  Like for
 * vectors, Arrow's builder cuts a longer value and pads a shorter one with
 * zeros.
 */
function checkFixedSizeBinaryWidths(
  value: unknown,
  type: DataType,
  column: string | undefined,
  row: number,
): void {
  if (typeof value !== "object" || value === null) return;
  if (DataType.isDictionary(type)) {
    checkFixedSizeBinaryWidths(value, type.dictionary, column, row);
  } else if (isFixedSizeBinary(type)) {
    const length = listValueLength(value);
    if (length !== undefined && length !== type.byteWidth) {
      const name = column === undefined ? "" : ` for column '${column}'`;
      throw new Error(
        `Expected a binary value of ${type.byteWidth} bytes${name} but found ${length} bytes at row ${row}`,
      );
    }
  } else if (isList(type) || isLargeList(type) || isFixedSizeList(type)) {
    if (!Array.isArray(value)) return;
    const child = type.children[0].type;
    for (const item of value) {
      checkFixedSizeBinaryWidths(item, child, column, row);
    }
  } else if (DataType.isStruct(type)) {
    // Read each field the way Arrow's StructBuilder does: by position for an
    // array, with get() only for a plain Map (a Map subclass is read by
    // property, like any other object).
    for (const [index, child] of type.children.entries()) {
      const field = Array.isArray(value)
        ? value[index]
        : isPlainMap(value)
          ? value.get(child.name)
          : hasField(value, child.name)
            ? (value as Record<string, unknown>)[child.name]
            : undefined;
      checkFixedSizeBinaryWidths(field, child.type, column, row);
    }
  } else if (DataType.isMap(type)) {
    const [key, item] = type.children[0].type.children;
    const entries = utilTypes.isMap(value)
      ? Array.from(value)
      : Object.entries(value);
    for (const [k, v] of entries) {
      checkFixedSizeBinaryWidths(k, key.type, column, row);
      checkFixedSizeBinaryWidths(v, item.type, column, row);
    }
  }
}

/** True for a list type, or one that holds a list at any depth. */
function holdsList(type: DataType): boolean {
  return (
    isList(type) ||
    isLargeList(type) ||
    isFixedSizeList(type) ||
    (type.children ?? []).some((child) => holdsList(child.type))
  );
}

/** True for a type whose Arrow builder inputs need validation. */
function holdsCheckedValues(type: DataType): boolean {
  return (
    holdsList(type) ||
    DataType.isBool(type) ||
    DataType.isTimestamp(type) ||
    DataType.isDate(type) ||
    (type.children ?? []).some((child) => holdsCheckedValues(child.type))
  );
}

/**
 * Throws if a list value is a string, number, boolean or bigint, or a Bool
 * value is a string, or a date or timestamp cannot be stored in its column.
 * Checks also apply inside lists, structs and maps. Arrow's list
 * builder reads any value by length and index, so it would store "abc" as
 * ["a", "b", "c"] and a number or boolean as an empty list.  Its Bool builder
 * stores every string, "true" included, as false.
 */
function checkArrowBuilderValues(
  value: unknown,
  type: DataType,
  column: string | undefined,
  row: number,
): void {
  if (value === null || value === undefined) return;
  if (DataType.isTimestamp(type)) {
    checkedTimestampTicks(value, type);
    return;
  }
  if (DataType.isDate(type)) {
    checkedDateTicks(value, type);
    return;
  }
  if (DataType.isBool(type)) {
    if (typeof value === "string" || value instanceof String) {
      const name = column === undefined ? "" : ` for column '${column}'`;
      throw new Error(
        `Expected a boolean${name} but found string ${JSON.stringify(String(value))} at row ${row}`,
      );
    }
    return;
  }
  if (isList(type) || isLargeList(type) || isFixedSizeList(type)) {
    const name = column === undefined ? "" : ` for column '${column}'`;
    if (utilTypes.isDataView(value)) {
      throw new Error(
        `Expected a list${name} but found DataView at row ${row}`,
      );
    }
    if (
      (typeof value !== "object" && typeof value !== "function") ||
      value instanceof String
    ) {
      const shown =
        typeof value === "string" || value instanceof String
          ? JSON.stringify(String(value))
          : typeof value === "bigint"
            ? `${value}n`
            : String(value);
      throw new Error(
        `Expected a list${name} but found ${typeof value === "object" ? "string" : typeof value} ${shown} at row ${row}`,
      );
    }
    // The builder reads typed arrays by index too, so their elements are
    // checked like array items.
    if (!Array.isArray(value) && !ArrayBuffer.isView(value)) {
      return;
    }
    const child = type.children[0].type;
    if (!holdsCheckedValues(child)) return;
    for (const item of value as ArrayLike<unknown> & Iterable<unknown>) {
      checkArrowBuilderValues(item, child, column, row);
    }
  } else if (DataType.isStruct(type)) {
    if (typeof value !== "object") return;
    // Read each field the way Arrow's StructBuilder does, like
    // checkFixedSizeBinaryWidths.
    for (const [index, child] of type.children.entries()) {
      if (!holdsCheckedValues(child.type)) continue;
      const field = Array.isArray(value)
        ? value[index]
        : isPlainMap(value)
          ? value.get(child.name)
          : hasField(value, child.name)
            ? (value as Record<string, unknown>)[child.name]
            : undefined;
      checkArrowBuilderValues(field, child.type, column, row);
    }
  } else if (DataType.isMap(type)) {
    if (typeof value !== "object") return;
    const [key, item] = type.children[0].type.children;
    const entries = utilTypes.isMap(value)
      ? Array.from(value)
      : Object.entries(value);
    for (const [k, v] of entries) {
      checkArrowBuilderValues(k, key.type, column, row);
      checkArrowBuilderValues(v, item.type, column, row);
    }
  }
}

/**
 * A valid value of the type, for a row that is only added to be dropped again
 * or that a null parent hides.  Null for types that need none.
 */
function fillerValue(type: DataType): unknown {
  if (isFixedSizeList(type)) {
    return new Array(type.listSize).fill(fillerValue(type.children[0].type));
  }
  if (isInt(type)) {
    return type.bitWidth === 64 ? BigInt(0) : 0;
  }
  if (isFloat(type)) {
    return 0;
  }
  if (isDuration(type) || (isTime(type) && type.bitWidth === 64)) {
    return BigInt(0);
  }
  if (isDecimal(type)) {
    return new Uint32Array(type.bitWidth / 32);
  }
  if (isFixedSizeBinary(type)) {
    return new Uint8Array(type.byteWidth);
  }
  return isBool(type) ? false : null;
}

/** Like fillerValue, but also fills vectors inside lists, structs and maps. */
function nestedFillerValue(type: DataType): unknown {
  if (!holdsFixedSizeList(type)) {
    return fillerValue(type);
  }
  if (DataType.isStruct(type)) {
    // Arrow's StructBuilder reads an array by position.
    return type.children.map((child) => nestedFillerValue(child.type));
  }
  if (DataType.isMap(type)) {
    const [key, item] = type.children[0].type.children;
    return new Map([
      [nestedFillerValue(key.type), nestedFillerValue(item.type)],
    ]);
  }
  const item = nestedFillerValue(type.children[0].type);
  return isFixedSizeList(type) ? new Array(type.listSize).fill(item) : [item];
}

/**
 * Dictionary key of a value in a binary column: the bytes that Arrow stores.
 *
 * Arrow's own key is the value as a string, which is equal for some different
 * bytes. It is kept, with another prefix, for values that Arrow does not read
 * as plain bytes.
 */
function binaryDictionaryKey(v: unknown): string {
  if (
    ArrayBuffer.isView(v) ||
    v instanceof ArrayBuffer ||
    v instanceof SharedArrayBuffer ||
    typeof v === "string" ||
    Array.isArray(v) ||
    utilTypes.isSet(v)
  ) {
    return bytesKey(arrowUtil.toUint8Array(v as Uint8Array));
  }
  return `value:${v}`;
}

/** Like binaryDictionaryKey, but Arrow writes other views item by item here. */
function fixedSizeBinaryDictionaryKey(v: unknown): string {
  return utilTypes.isUint8Array(v) ? bytesKey(v) : `value:${v}`;
}

function bytesKey(v: Uint8Array): string {
  const bytes = Buffer.from(v.buffer, v.byteOffset, v.byteLength);
  return `bytes:${bytes.toString("latin1")}`;
}

type DictBuilderOptions = Parameters<typeof makeBuilder>[0] & {
  dictionaryHashFunction?: (value: unknown) => string;
};

/** Builder options with byte-exact hashing for any binary dictionary in `type`. */
function binaryDictOptions(
  type: DataType,
  nullValues: unknown[],
): DictBuilderOptions | undefined {
  if (DataType.isDictionary(type)) {
    const v = type.dictionary;
    if (isFixedSizeBinary(v)) {
      const dictionaryHashFunction = fixedSizeBinaryDictionaryKey;
      return { type, nullValues, dictionaryHashFunction };
    }
    return isBinary(v) ||
      isLargeBinary(v) ||
      (v.typeId as number) === BINARY_VIEW_TYPE_ID
      ? { type, nullValues, dictionaryHashFunction: binaryDictionaryKey }
      : undefined;
  }
  const fields = type.children;
  if (!fields?.length) return undefined;
  const opts = fields.map((c) => binaryDictOptions(c.type, nullValues));
  if (!opts.some(Boolean)) return undefined;
  return {
    type,
    nullValues,
    children: fields.map((c, i) => opts[i] ?? { type: c.type, nullValues }),
  };
}

function vectorFromArray(
  // biome-ignore lint/suspicious/noExplicitAny: skip
  data: any,
  type?: DataType,
  recordColumn = false,
  column?: string,
) {
  if (type !== undefined && holdsFixedSizeList(type)) {
    for (const [row, value] of (data as unknown[]).entries()) {
      checkNestedFixedSizeLists(value, type, column, row);
    }
  }
  if (type !== undefined && holdsFixedSizeBinary(type)) {
    for (const [row, value] of (data as unknown[]).entries()) {
      checkFixedSizeBinaryWidths(value, type, column, row);
    }
  }
  // Float vectors are left to the vector fast path below, like in
  // numberConverter.
  if (
    type !== undefined &&
    holdsCheckedValues(type) &&
    !(DataType.isFixedSizeList(type) && DataType.isFloat(type.valueType))
  ) {
    for (const [row, value] of (data as unknown[]).entries()) {
      checkArrowBuilderValues(value, type, column, row);
    }
  }
  // Workaround for: https://github.com/apache/arrow/issues/45862
  // If FSL type with float
  if (DataType.isFixedSizeList(type) && DataType.isFloat(type.valueType)) {
    const listSize = type.listSize;
    const extendedData = [...data, new Array(listSize).fill(0.0)];
    checkFixedSizeListLengths(extendedData, listSize, column);
    const array =
      (recordColumn
        ? buildFloatFixedSizeList(extendedData, type)
        : undefined) ?? badVectorFromArray(extendedData, type);
    return array.slice(0, data.length);
  } else if (type === undefined) {
    return badVectorFromArray(data);
  } else {
    if (isFixedSizeList(type)) {
      checkFixedSizeListLengths(data, type.listSize, column);
    }
    const isContainer =
      isList(type) ||
      isLargeList(type) ||
      isFixedSizeList(type) ||
      DataType.isStruct(type) ||
      DataType.isMap(type);
    const nullValues = isContainer ? [null, undefined] : [null];
    const binaryOpts = binaryDictOptions(type, nullValues);
    if (isContainer || binaryOpts !== undefined) {
      // Arrow's own vectorFromArray only treats null as null.  For undefined
      // elements or a field that a struct, also one inside a list or map,
      // leaves out, it would store 0, "" or false.
      const builder = makeBuilder(binaryOpts ?? { type, nullValues });
      for (const value of data) {
        builder.append(value);
      }
      if (
        data.length > 0 &&
        (holdsFixedSizeList(type) ||
          (isFixedSizeList(type) && data.at(-1) == null))
      ) {
        // The same issue as for the floats above: before version 20, Arrow
        // leaves out the child values of null rows at the end.  For vectors
        // inside another container, the last one can be null in any row.
        builder.append(nestedFillerValue(type));
        return builder.finish().toVector().slice(0, data.length);
      }
      const vector = builder.finish().toVector();
      // Match Arrow's vectorFromArray, which memoizes top-level dictionaries.
      return DataType.isDictionary(vector.type) ? vector.memoize() : vector;
    }
    return badVectorFromArray(data, type);
  }
}

/** Options to control the makeArrowTable call. */
export class MakeArrowTableOptions {
  /*
   * Schema of the data.
   *
   * If this is not provided then the data type will be inferred from the
   * JS type.  Integer numbers will become int64, floating point numbers
   * will become float64 and arrays will become variable sized lists with
   * the data type inferred from the first element in the array.
   *
   * The schema must be specified if there are no records (e.g. to make
   * an empty table)
   */
  schema?: SchemaLike;

  /*
   * Mapping from vector column name to expected type
   *
   * Lance expects vector columns to be fixed size list arrays (i.e. tensors)
   * However, `makeArrowTable` will not infer this by default (it creates
   * variable size list arrays).  This field can be used to indicate that a column
   * should be treated as a vector column and converted to a fixed size list.
   *
   * The keys should be the names of the vector columns.  The value specifies the
   * expected data type of the vector columns.
   *
   * If `schema` is provided then this field is ignored.
   *
   * By default, the column named "vector" will be assumed to be a float32
   * vector column.
   */
  vectorColumns: Record<string, VectorColumnOptions> = {
    vector: new VectorColumnOptions(),
  };
  embeddings?: EmbeddingFunction<unknown>;
  embeddingFunction?: EmbeddingFunctionConfig;

  /**
   * If true then string columns will be encoded with dictionary encoding
   *
   * Set this to true if your string columns tend to repeat the same values
   * often.  For more precise control use the `schema` property to specify the
   * data type for individual columns.
   *
   * If `schema` is provided then this property is ignored.
   */
  dictionaryEncodeStrings: boolean = false;

  constructor(values?: Partial<MakeArrowTableOptions>) {
    const defaultVectorColumns = this.vectorColumns;
    Object.assign(this, values);
    hasDefaultVectorColumns.set(
      this,
      this.vectorColumns === defaultVectorColumns,
    );
  }
}

/**
 * An enhanced version of the apache-arrow makeTable function from Apache Arrow
 * that supports nested fields and embeddings columns.
 *
 * (typically you do not need to call this function.  It will be called automatically
 * when creating a table or adding data to it)
 *
 * This function converts an array of Record<String, any> (row-major JS objects)
 * to an Arrow Table (a columnar structure)
 *
 * If a schema is provided then it will be used to determine the resulting array
 * types.  Fields will also be reordered to fit the order defined by the schema.
 *
 * A `Date` is rounded down to the unit of its timestamp column, including dates
 * before 1970.  For example, a column in seconds drops the milliseconds.
 * Timestamp ticks must fit in a signed 64-bit integer. If row data passed to
 * `createTable`, `add`, or `mergeInsert` exceeds that range, conversion throws
 * a `RangeError`. Choose a coarser timestamp unit in the table schema when you
 * need a wider date range and can accept less precision.
 *
 * A date column takes a `Date` or integer epoch milliseconds (a date64 column
 * also a `bigint`); a date32 column keeps the UTC day of the value.  Other
 * values, such as a string or an Invalid Date, are rejected instead of being
 * stored as 1970-01-01. The same validation applies inside maps, including
 * checks for values outside the date column's storage range. Convert date
 * strings to valid `Date` values before passing rows to `createTable`,
 * `add`, or `mergeInsert`.
 *
 * Integer, time and duration columns of any width accept both `number` and
 * `bigint` values, also inside lists, maps and structs.  Float columns accept
 * `bigint` values too (converted to `number`), except float vector
 * (fixed-size list) columns.
 *
 * A decimal column takes a `number`, a `bigint` or a string such as `"1.25"`,
 * also inside lists, maps and structs.  A `bigint` is a whole number like any
 * other: `5` and `5n` are both stored as 5.00 in a column with scale 2.  Digits
 * beyond the scale are rounded, half away from zero.  A value that does not fit
 * the precision throws a `RangeError`, and `NaN`, `Infinity` or text that is not
 * a number throws a `TypeError`.  A decimal returned by a query can be passed back
 * as it is to a column with the same scale and bit width.  Do not turn it into a
 * string or number first: that gives the integer without the scale, 125 for 1.25.
 *
 * If a schema is not provided then the types will be inferred and the field order
 * will be controlled by the order of properties in the first record.  If a type
 * is inferred it will always be nullable.
 *
 * If not all fields are found in the data, then a subset of the schema will be
 * returned.
 *
 * A value that only some records leave out is null.  Writing it to a column that
 * is not nullable fails, like an explicit null.  The same applies to a field that a
 * struct inside a list or map leaves out.
 *
 * An empty object in a struct column is a struct whose fields are all null, not a
 * null struct.  If no record sets a field of the struct, a schema is required.
 *
 * A field that is not part of the provided schema is an error, at any depth.  A
 * struct or record field whose value is `undefined` is ignored.
 *
 * A string-keyed map column (`Utf8`, `LargeUtf8`, or `Utf8View` keys) accepts a
 * plain object (including `{}`) in addition to a `Map`, including inside nested
 * structs and maps, when a schema declares the map type.  Without a declared map
 * schema, plain objects are still inferred as `Struct` (and `{}` still requires a
 * schema or another row that sets a field).  Inside a plain object converted to a
 * map, an enumerable own property whose value is `undefined` is kept as an entry
 * with a `null` value rather than ignored like a struct field, matching
 * `new Map(Object.entries(obj))`; omit the key if you do not want a `null` entry.
 * In plain-object maps outside lists and explicit `Map`s, mismatched plain-object
 * values for scalar or non-string-keyed map value types are rejected; pass a value
 * matching the declared type (or a `Map` for non-string-keyed nested maps)
 * instead.  Inside lists and explicit `Map`s, a plain object given for a map with
 * integer, float, time, duration or timestamp keys must have property names that
 * are numbers of that type, such as `{ 1: "a" }`; any other name throws a
 * `TypeError`.  When two map keys convert to the same JavaScript value (for example
 * `1` and `1n` in an `Int64` map, or floats that round to the same `Float16`
 * value), conversion throws an error instead of dropping an earlier entry.  Other
 * keys that Arrow stores as equal, and maps holding timestamps or dates, can keep
 * duplicate keys; pass an Arrow table when you need to preserve duplicate keys.
 *
 * A list column takes an array or a typed array, also inside lists, maps and
 * structs.  A string, number, boolean or `bigint` is rejected instead of being
 * stored as a list of its characters or as an empty list (except in float vector
 * (fixed-size list) columns).
 *
 * A boolean column rejects a string, also inside lists, maps and structs,
 * instead of storing it as `false` (`"true"` included).
 *
 * Rows returned by a query can be passed back as they are.  The Arrow vectors
 * and rows that `toArray()` returns for list, struct and map values are read as
 * arrays, records and `Map`s.  A map with a duplicate key is rejected, because a
 * `Map` cannot hold it.
 *
 * If the input is empty then a schema must be provided to create an empty table.
 *
 * When a schema is not specified then data types will be inferred.  The inference
 * rules are as follows:
 *
 *  - boolean => Bool
 *  - number => Float64
 *  - bigint => Int64
 *  - String => Utf8
 *  - Buffer => Binary
 *  - Date => Timestamp (millisecond)
 *  - Record<String, any> => Struct
 *  - Array<any> => List
 * @example
 * ```ts
 * import { fromTableToBuffer, makeArrowTable } from "../arrow";
 * import { Field, FixedSizeList, Float16, Float32, Int32, Schema } from "apache-arrow";
 *
 * const schema = new Schema([
 *   new Field("a", new Int32()),
 *   new Field("b", new Float32()),
 *   new Field("c", new FixedSizeList(3, new Field("item", new Float16()))),
 *  ]);
 *  const table = makeArrowTable([
 *    { a: 1, b: 2, c: [1, 2, 3] },
 *    { a: 4, b: 5, c: [4, 5, 6] },
 *    { a: 7, b: 8, c: [7, 8, 9] },
 *  ], { schema });
 * ```
 *
 * By default it assumes that the column named `vector` is a vector column
 * and it will be converted into a fixed size list array of type float32.
 * The `vectorColumns` option can be used to support other vector column
 * names and data types.
 *
 * ```ts
 * const schema = new Schema([
 *   new Field("a", new Float64()),
 *   new Field("b", new Float64()),
 *   new Field(
 *     "vector",
 *     new FixedSizeList(3, new Field("item", new Float32()))
 *   ),
 * ]);
 * const table = makeArrowTable([
 *   { a: 1, b: 2, vector: [1, 2, 3] },
 *   { a: 4, b: 5, vector: [4, 5, 6] },
 *   { a: 7, b: 8, vector: [7, 8, 9] },
 * ]);
 * assert.deepEqual(table.schema, schema);
 * ```
 *
 * You can specify the vector column types and names using the options as well
 *
 * ```ts
 * const schema = new Schema([
 *   new Field('a', new Float64()),
 *   new Field('b', new Float64()),
 *   new Field('vec1', new FixedSizeList(3, new Field('item', new Float16()))),
 *   new Field('vec2', new FixedSizeList(3, new Field('item', new Float16())))
 * ]);
 * const table = makeArrowTable([
 *   { a: 1, b: 2, vec1: [1, 2, 3], vec2: [2, 4, 6] },
 *   { a: 4, b: 5, vec1: [4, 5, 6], vec2: [8, 10, 12] },
 *   { a: 7, b: 8, vec1: [7, 8, 9], vec2: [14, 16, 18] }
 * ], {
 *   vectorColumns: {
 *     vec1: { type: new Float16() },
 *     vec2: { type: new Float16() }
 *   }
 * }
 * assert.deepEqual(table.schema, schema)
 * ```
 */
export function makeArrowTable(
  data: Array<Record<string, unknown>>,
  options?: Partial<MakeArrowTableOptions>,
  metadata?: Map<string, string>,
): ArrowTable {
  return makeArrowTableInternal(data, options, metadata);
}

/** @internal */
export function makeArrowTableInternal(
  data: Array<Record<string, unknown>>,
  options?: Partial<MakeArrowTableOptions>,
  metadata?: Map<string, string>,
  internalOptions?: { schemaTrusted?: boolean },
): ArrowTable {
  const opt = new MakeArrowTableOptions(options !== undefined ? options : {});
  const trusted = new Set<DataType>();
  let schema: Schema | undefined = undefined;
  if (opt.schema !== undefined && opt.schema !== null) {
    schema = sanitizeSchema(opt.schema);
    if (internalOptions?.schemaTrusted) {
      for (const field of schema.fields) {
        if (isTrustedFloatVectorType(field.type)) {
          trusted.add(field.type);
        }
      }
    }
    schema = validateSchemaEmbeddings(
      schema as Schema,
      data,
      options?.embeddingFunction,
    );
  }

  const mapFields =
    schema !== undefined &&
    schema.fields.some((field) => containsStringKeyedMap(field.type))
      ? new Map(schema.fields.map((field) => [field.name, field.type]))
      : undefined;
  const convertedMaps =
    mapFields !== undefined ? new WeakSet<Map<unknown, unknown>>() : undefined;
  const convertedRows =
    mapFields !== undefined
      ? new Map<number, Record<string, unknown>>()
      : undefined;
  const plainMaps =
    convertedMaps !== undefined && convertedRows !== undefined
      ? {
          convertedMaps,
          rows: convertedRows,
          convert: (value: unknown, type: DataType) =>
            isPlainMapObject(value)
              ? convertPlainObjectMap(value, type, convertedMaps)
              : undefined,
        }
      : undefined;
  data = plainRecords(data, mapFields, convertedMaps);

  if (schema !== undefined) {
    // Validate blob values up front and give every one the full
    // storage shape, so inference sees the same struct whether a row
    // passed bytes, a URI, or a partial struct.
    data = mapBlobInputs(data, schema, (value, field, row, storageField) => {
      if (value === undefined) {
        return value;
      }
      try {
        const normalized = coerceBlobValue(value, storageField);
        if (
          normalized === null ||
          !(storageField.type instanceof Struct) ||
          storageField.type.children.length === 2
        ) {
          return normalized;
        }
        // Keep even unused range children during schema inference. Otherwise
        // creating a range-capable table with inline data would lose them.
        return Object.fromEntries(
          storageField.type.children.map((child) => [
            child.name,
            normalized[child.name as keyof typeof normalized] ?? null,
          ]),
        );
      } catch (e) {
        throw new Error(
          `Invalid value for blob field ${field} at row ${row}: ${(e as Error).message}`,
        );
      }
    });
  }

  let schemaMetadata = schema?.metadata || new Map<string, string>();
  if (metadata !== undefined) {
    schemaMetadata = new Map([...schemaMetadata, ...metadata]);
  }

  if (
    data.length === 0 &&
    (options?.schema === undefined || options?.schema === null)
  ) {
    throw new Error("At least one record or a schema needs to be provided");
  } else if (data.length === 0) {
    if (schema === undefined) {
      throw new Error("A schema must be provided if data is empty");
    } else {
      schema = new Schema(schema.fields, schemaMetadata);
      validateBlobSchema(schema);
      return new ArrowTable(schema);
    }
  }

  let inferredSchema = inferSchema(data, schema, opt, plainMaps);
  if (convertedRows !== undefined && convertedRows.size > 0) {
    data = data.map((record, row) => convertedRows.get(row) ?? record);
  }
  if (schema === undefined && hasDefaultVectorColumns.get(opt) === true) {
    for (const field of inferredSchema.fields) {
      if (isTrustedFloatVectorType(field.type)) {
        trusted.add(field.type);
      }
    }
  }
  inferredSchema = new Schema(inferredSchema.fields, schemaMetadata);
  validateBlobSchema(inferredSchema);

  const finalColumns: Record<string, Vector> = Object.create(null);
  for (const field of inferredSchema.fields) {
    finalColumns[field.name] = transposeData(data, field, [], trusted);
  }

  return tableFromNamedColumns(inferredSchema, finalColumns);
}

function validateBlobSchema(schema: Schema): void {
  for (const field of schema.fields) {
    validateBlobField(field);
  }
}

function validateBlobField(field: Field): void {
  if (
    isFixedSizeList(field.type) &&
    containsBlobField(field.type.children[0])
  ) {
    throw new Error(
      "Blob fields inside FixedSizeList are not supported. Use List instead.",
    );
  }
  for (const child of field.type.children ?? []) {
    validateBlobField(child);
  }
}

function containsBlobField(field: Field): boolean {
  if (isBlobField(field)) {
    return true;
  }
  return (field.type.children ?? []).some((child: Field) =>
    containsBlobField(child),
  );
}

type BlobInputVisitor = (
  value: unknown,
  field: string,
  row: number,
  storageField: Field,
) => unknown;

/**
 * Calls `visit` on every value that lands in a blob column of `schema`,
 * including blobs nested in structs and lists, and replaces it with the
 * result. Records and arrays are copied only where a value changed, so the
 * caller's data is never mutated.
 */
function mapBlobInputs(
  data: Array<Record<string, unknown>>,
  schema: Schema,
  visit: BlobInputVisitor,
): Array<Record<string, unknown>> {
  if (!schema.fields.some(containsBlobField)) {
    return data;
  }
  return data.map((record, row) =>
    isObject(record)
      ? mapBlobFields(record, schema.fields, "", row, visit)
      : record,
  );
}

function copyStructRecord(
  record: Record<string, unknown>,
  fields: Field[],
): Record<string, unknown> {
  const out = Object.assign(
    Object.create(null) as Record<string, unknown>,
    record,
  );
  for (const field of fields) {
    if (!Object.hasOwn(out, field.name) && hasField(record, field.name)) {
      out[field.name] = record[field.name];
    }
  }
  return out;
}

function mapBlobFields(
  record: Record<string, unknown>,
  fields: Field[],
  prefix: string,
  row: number,
  visit: BlobInputVisitor,
): Record<string, unknown> {
  let source: Record<string, unknown> | undefined;
  let out: Record<string, unknown> | undefined;
  for (const field of fields) {
    if (!containsBlobField(field)) {
      continue;
    }
    source ??= readStructRow(record);
    if (!hasField(source, field.name)) {
      continue;
    }
    const value = source[field.name];
    const mapped = mapBlobField(
      value,
      field,
      `${prefix}${field.name}`,
      row,
      visit,
    );
    if (mapped !== value) {
      out ??= source === record ? copyStructRecord(record, fields) : source;
      setOwnProperty(out, field.name, mapped);
    }
  }
  return out ?? record;
}

function mapBlobField(
  value: unknown,
  field: Field,
  label: string,
  row: number,
  visit: BlobInputVisitor,
): unknown {
  if (isBlobField(field)) {
    return visit(value, label, row, field);
  }
  if (field.type instanceof Struct) {
    if (Array.isArray(value)) {
      let out: unknown[] | undefined;
      for (const [index, child] of field.type.children.entries()) {
        if (index >= value.length || !containsBlobField(child)) {
          continue;
        }
        const element = value[index];
        const mapped = mapBlobField(
          element,
          child,
          `${label}.${child.name}`,
          row,
          visit,
        );
        if (mapped !== element) {
          out ??= [...value];
          out[index] = mapped;
        }
      }
      return out ?? value;
    }
    if (utilTypes.isMap(value)) {
      let out: Map<unknown, unknown> | undefined;
      for (const child of field.type.children) {
        if (!containsBlobField(child) || !value.has(child.name)) {
          continue;
        }
        const element = value.get(child.name);
        const mapped = mapBlobField(
          element,
          child,
          `${label}.${child.name}`,
          row,
          visit,
        );
        if (mapped !== element) {
          out ??= new Map(value);
          out.set(child.name, mapped);
        }
      }
      return out ?? value;
    }
    if (isObject(value)) {
      return mapBlobFields(value, field.type.children, `${label}.`, row, visit);
    }
  }
  if ((isList(field.type) || isLargeList(field.type)) && Array.isArray(value)) {
    const child = field.type.children[0];
    let out: unknown[] | undefined;
    for (const [index, element] of value.entries()) {
      const mapped = mapBlobField(
        element,
        child,
        `${label}[${index}]`,
        row,
        visit,
      );
      if (mapped !== element) {
        out ??= [...value];
        out[index] = mapped;
      }
    }
    return out ?? value;
  }
  return value;
}

/**
 * Reads `Blob` / `File` values in the blob columns of `schema` into bytes so
 * the synchronous conversion in {@link makeArrowTable} can accept them.
 * Returns `data` itself when there is nothing to read.
 */
export async function resolveBlobInputs(
  data: Array<Record<string, unknown>>,
  schema?: SchemaLike,
): Promise<Array<Record<string, unknown>>> {
  if (schema === undefined || schema === null) {
    return data;
  }
  const sanitized = sanitizeSchema(schema);
  // Keyed by the Blob itself, so rows sharing one Blob (bare or as
  // `{ data }`) read it once and share the bytes.
  const reads = new Map<Blob, Promise<Uint8Array>>();
  mapBlobInputs(data, sanitized, (value) => {
    const source = blobToRead(value);
    if (source !== undefined && !reads.has(source)) {
      reads.set(
        source,
        source.arrayBuffer().then((buffer) => new Uint8Array(buffer)),
      );
    }
    return value;
  });
  if (reads.size === 0) {
    return data;
  }
  const bytes = new Map(
    await Promise.all(
      [...reads].map(async ([source, read]) => [source, await read] as const),
    ),
  );
  return mapBlobInputs(data, sanitized, (value) => {
    const source = blobToRead(value);
    return source === undefined
      ? value
      : withBlobBytes(value, bytes.get(source) as Uint8Array);
  });
}

function isPlainMap(value: unknown): value is Map<unknown, unknown> {
  if (!utilTypes.isMap(value)) {
    return false;
  }
  if (value instanceof Map) {
    return value.constructor === Map;
  }
  const proto = Object.getPrototypeOf(value);
  const rootProto = proto === null ? null : Object.getPrototypeOf(proto);
  return rootProto !== null && Object.getPrototypeOf(rootProto) === null;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    !utilTypes.isRegExp(value) &&
    !utilTypes.isDate(value) &&
    !utilTypes.isSet(value) &&
    !utilTypes.isMap(value) &&
    !(value instanceof Buffer) &&
    !ArrayBuffer.isView(value)
  );
}

/** Whether a value is the proxy Arrow returns for one struct value. */
function isStructRow(value: object): value is Record<string, unknown> {
  return isArrowRow(value) && !isMapRow(value);
}

// Both kinds of row have the tag "Row", in every supported version of Arrow.
function isArrowRow(value: object): boolean {
  return Object.prototype.toString.call(value) === "[object Row]";
}

function isMapRow(value: object): value is Iterable<[unknown, unknown]> {
  return (
    isArrowRow(value) &&
    (value as Record<symbol, unknown>)[Symbol.for("keys")] !== undefined
  );
}

/**
 * Whether the first item that is not null is an object.  Lists of numbers are
 * told apart by that item alone, and without calling an element getter.
 */
function startsWithObject(values: unknown[]): boolean {
  for (let i = 0; i < values.length; i++) {
    const item = Object.getOwnPropertyDescriptor(values, i);
    if (item?.get !== undefined) {
      return false;
    }
    if (item?.value != null) {
      return typeof item.value === "object";
    }
  }
  return false;
}

/**
 * Replaces the Arrow vectors and rows that a query returns for list, struct and
 * map values with arrays, records and `Map`s, at any depth.  A value that holds
 * none is returned itself, so the caller's data is never mutated.
 */
function plainValue(value: unknown): unknown {
  if (
    typeof value !== "object" ||
    value === null ||
    ArrayBuffer.isView(value)
  ) {
    return value;
  }
  if (Array.isArray(value)) {
    if (!startsWithObject(value)) {
      return value;
    }
    const out = value.map(plainValue);
    return out.some((item, i) => item !== value[i]) ? out : value;
  }
  if (isMapRow(value)) {
    const entries = Array.from(value, ([key, item]): [unknown, unknown] => [
      plainValue(key),
      plainValue(item),
    ]);
    const map = new Map(entries);
    // Arrow allows a key to repeat, and a Map would keep only its last entry.
    if (map.size !== entries.length) {
      throw new Error(
        "Cannot convert an Arrow map with a duplicate key to a Map. " +
          "Pass an Arrow table to keep every entry.",
      );
    }
    return map;
  }
  if (isPlainMap(value)) {
    let changed = false;
    const entries: [unknown, unknown][] = [];
    for (const [key, item] of value) {
      const plainKey = plainValue(key);
      const plainItem = plainValue(item);
      if (plainKey !== key || plainItem !== item) {
        changed = true;
      }
      entries.push([plainKey, plainItem]);
    }
    return changed ? new Map(entries) : value;
  }
  if (isArrowVector(value)) {
    return Array.from(value, plainValue);
  }
  return isStructValue(value) ? plainRecord(value) : value;
}

function setOwnProperty(
  target: Record<string, unknown>,
  key: string,
  value: unknown,
): void {
  if (key === "__proto__") {
    Object.defineProperty(target, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  } else {
    target[key] = value;
  }
}

/** Whether a struct type has a column that a method of Arrow's row hides. */
const hidesColumn = new WeakMap<object, boolean>();

/**
 * Copies a struct value that Arrow returned to a plain object if one of its
 * columns is hidden, and returns any other record as it is.
 *
 * Arrow's row object has methods such as `toString`, and they hide a column
 * with the same name. Only those columns are read in another way, so a value
 * that the caller set on the row is kept.
 */
export function readStructRow(
  row: Record<string, unknown>,
): Record<string, unknown> {
  const parent = Symbol.for("parent");
  // All rows of a table share the type, so the names are looked at once.
  const type = (row as Record<symbol, { type?: Struct }>)?.[parent]?.type;
  if (!type?.children || hidesColumn.get(type) === false) {
    return row;
  }
  // Only Arrow's own rows: the row has a parent and its prototype has none.
  const methods = isStructRow(row) ? Object.getPrototypeOf(row) : undefined;
  if (methods?.[parent] !== null) {
    return row;
  }
  const hides = type.children.some(
    ({ name }) => name === "__proto__" || name in methods,
  );
  hidesColumn.set(type, hides);
  if (!hides) {
    return row;
  }
  const out: Record<string, unknown> = {};
  let stored: Map<string, unknown> | undefined;
  for (const name of Object.keys(row)) {
    let value = row[name];
    if (name === "__proto__" || (name in methods && value === methods[name])) {
      stored ??= new Map(row as unknown as Iterable<[string, unknown]>);
      value = stored.get(name);
    }
    setOwnProperty(out, name, value);
  }
  return out;
}

function plainRecord(record: Record<string, unknown>): Record<string, unknown> {
  if (!isObject(record)) {
    return record;
  }
  let out: Record<string, unknown> | undefined;
  if (isStructRow(record)) {
    const read = readStructRow(record);
    out = read === record ? { ...record } : read;
  }
  for (const [name, value] of Object.entries(out ?? record)) {
    const plain = plainValue(value);
    if (plain !== value) {
      out ??= { ...record };
      setOwnProperty(out, name, plain);
    }
  }
  return out ?? record;
}

function containsStringKeyedMap(type: DataType): boolean {
  const inner = unwrapDictionary(type);
  if (inner === undefined) {
    return false;
  }
  if (isStringKeyedMap(inner)) {
    return true;
  }
  return (inner.children ?? []).some((child) =>
    containsStringKeyedMap(child.type),
  );
}

function hasProxyInChain(record: object): boolean {
  let cur: object | null = record;
  while (cur !== null && cur !== Object.prototype) {
    if (utilTypes.isProxy(cur)) {
      return true;
    }
    cur = Object.getPrototypeOf(cur);
  }
  return false;
}

function isPlainMapObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  if (
    prototype === Object.prototype ||
    prototype === null ||
    isCrossRealmObjectPrototype(prototype)
  ) {
    return true;
  }
  return isPlainRecord(value);
}

/**
 * Converts plain objects in string-keyed map columns directly into `Map`
 * instances tracked in `convertedMaps`. Preserves exact `ownKeys` order, reads
 * dynamic sources once, and keeps existing JS `Map` and non-map inputs intact.
 */
function findStructFieldOwner(record: object, key: string): object | null {
  let owner: object | null = record;
  while (owner !== null && !Object.hasOwn(owner, key)) {
    owner = Object.getPrototypeOf(owner);
  }
  if (owner === null) {
    return null;
  }
  if (owner === record) {
    return owner;
  }
  if (owner === Object.prototype) {
    return null;
  }
  if (isCrossRealmObjectPrototype(owner)) {
    return isUntouchedCrossRealmBuiltin(owner, key) ? null : owner;
  }
  if ((owner as Record<symbol, unknown>)[Symbol.for("parent")] === null) {
    return null;
  }
  return owner;
}

function createNullRecordSnapshot(
  resolved: [string, unknown][],
): Record<string, unknown> {
  const snapshot: Record<string, unknown> = Object.create(null);
  for (const [name, plain] of resolved) {
    defineOwnDataProperty(snapshot, name, plain);
  }
  return snapshot;
}

function convertPlainObjectMap(
  source: Record<string, unknown>,
  type: DataType,
  convertedMaps: WeakSet<Map<unknown, unknown>>,
): Map<unknown, unknown> {
  const valueFieldType = recordChildType(type, "");
  const entries = Object.entries(source);
  const map = new Map<unknown, unknown>();
  for (let i = 0; i < entries.length; i++) {
    const [name, child] = entries[i];
    map.set(name, convertInMap(child, valueFieldType, convertedMaps));
  }
  convertedMaps.add(map);
  return map;
}

function plainValueForMap(
  value: unknown,
  type: DataType | undefined,
  convertedMaps: WeakSet<Map<unknown, unknown>>,
): unknown {
  if (
    value === null ||
    (typeof value !== "object" && typeof value !== "function") ||
    ArrayBuffer.isView(value)
  ) {
    return value;
  }
  if (type === undefined || !containsStringKeyedMap(type)) {
    return plainValue(value);
  }
  if (Array.isArray(value)) {
    return plainValue(value);
  }
  if (isStringKeyedMap(type) && isPlainMapObject(value)) {
    return convertPlainObjectMap(value, type, convertedMaps);
  }
  if (isPlainRecord(value)) {
    if (DataType.isStruct(type)) {
      return plainStructForMap(value, type, convertedMaps);
    }
    return plainValue(value);
  }
  if (DataType.isStruct(type) && isPlainMap(value)) {
    let changed = false;
    const entries: [unknown, unknown][] = [];
    for (const [key, item] of Map.prototype.entries.call(value)) {
      const plainItem = plainValueForMap(
        item,
        typeof key === "string" ? recordChildType(type, key) : undefined,
        convertedMaps,
      );
      if (plainItem !== item) {
        changed = true;
      }
      entries.push([key, plainItem]);
    }
    return changed ? new Map(entries) : value;
  }
  if (isStructRow(value)) {
    return plainStructForMap(value, type, convertedMaps);
  }
  return plainValue(value);
}

function plainStructForMap(
  record: Record<string, unknown>,
  type: DataType | undefined,
  convertedMaps: WeakSet<Map<unknown, unknown>>,
): Record<string, unknown> {
  let out: Record<string, unknown> | undefined;
  if (!isPlainRecord(record as unknown) && isStructRow(record)) {
    const read = readStructRow(record);
    out = read === record ? { ...record } : read;
  }
  const source = out ?? record;
  const entries = Object.entries(source);
  let changed = false;
  const resolved: [string, unknown][] = new Array(entries.length);
  for (let i = 0; i < entries.length; i++) {
    const [name, value] = entries[i];
    const plain = plainValueForMap(
      value,
      recordChildType(type, name),
      convertedMaps,
    );
    if (plain !== value) {
      changed = true;
    }
    resolved[i] = [name, plain];
  }
  if (out !== undefined) {
    for (const [name, plain] of resolved) {
      defineOwnDataProperty(out, name, plain);
    }
    return out;
  }
  return changed ? createRecordSnapshot(source, resolved) : record;
}

function convertInMap(
  value: unknown,
  type: DataType | undefined,
  convertedMaps: WeakSet<Map<unknown, unknown>>,
): unknown {
  if (
    value === null ||
    (typeof value !== "object" && typeof value !== "function") ||
    ArrayBuffer.isView(value)
  ) {
    return value;
  }
  if (Array.isArray(value)) {
    const target = unwrapDictionary(type);
    if (DataType.isMap(target)) {
      return value;
    }
    const length = value.length;
    const raw = new Array<unknown>(length);
    for (let i = 0; i < length; i++) {
      raw[i] = value[i];
    }
    const out = new Array<unknown>(length);
    for (let i = 0; i < length; i++) {
      out[i] = convertInMap(
        raw[i],
        arrayItemType(target, i, true),
        convertedMaps,
      );
    }
    return out;
  }
  if (isStringKeyedMap(type) && isPlainMapObject(value)) {
    return convertPlainObjectMap(value, type, convertedMaps);
  }
  if (isPlainRecord(value)) {
    if (DataType.isStruct(type)) {
      const entries = Object.entries(value);
      const seen = new Set<string>(entries.map(([name]) => name));
      const resolved: [string, unknown][] = new Array(entries.length);
      for (let i = 0; i < entries.length; i++) {
        const [name, child] = entries[i];
        resolved[i] = [
          name,
          convertInMap(child, recordChildType(type, name), convertedMaps),
        ];
      }
      const proxyInChain = hasProxyInChain(value);
      for (const field of type.children) {
        if (seen.has(field.name)) {
          continue;
        }
        if (findStructFieldOwner(value, field.name) === null) {
          if (proxyInChain) {
            const child = value[field.name];
            if (
              child !== undefined &&
              !isUntouchedBuiltinValue(value, field.name, child)
            ) {
              resolved.push([
                field.name,
                convertInMap(child, field.type, convertedMaps),
              ]);
            }
          }
          continue;
        }
        const child = value[field.name];
        resolved.push([
          field.name,
          convertInMap(child, field.type, convertedMaps),
        ]);
      }
      return createNullRecordSnapshot(resolved);
    }
    return value;
  }
  if (isMapRow(value)) {
    const target = unwrapDictionary(type);
    const [keyField, valueField] = DataType.isMap(target)
      ? target.children[0].type.children
      : [];
    const entries = Array.from(value, ([key, item]): [unknown, unknown] => [
      convertInMap(key, keyField?.type, convertedMaps),
      convertInMap(item, valueField?.type, convertedMaps),
    ]);
    const map = new Map(entries);
    if (map.size !== entries.length) {
      throw new Error(
        "Cannot convert an Arrow map with a duplicate key to a Map. " +
          "Pass an Arrow table to keep every entry.",
      );
    }
    return map;
  }
  if (utilTypes.isMap(value)) {
    const target = unwrapDictionary(type);
    const mapStruct = DataType.isStruct(target) && isPlainMap(value);
    const mapType = DataType.isMap(target);
    if (!mapStruct && !mapType && !isPlainMap(value)) {
      return value;
    }
    const [keyField, valueField] = mapType
      ? target.children[0].type.children
      : [];
    const rawEntries = Array.from(value, ([key, item]): [unknown, unknown] => [
      key,
      item,
    ]);
    const map = new Map<unknown, unknown>();
    for (const [key, item] of rawEntries) {
      const plainKey = convertInMap(
        key,
        mapType ? keyField?.type : undefined,
        convertedMaps,
      );
      if (map.has(plainKey)) {
        throw new Error(
          "Cannot convert a map with a duplicate key to a Map. " +
            "Pass an Arrow table to keep every entry.",
        );
      }
      const plainItem = convertInMap(
        item,
        mapType
          ? valueField?.type
          : mapStruct && typeof key === "string"
            ? recordChildType(target, key)
            : undefined,
        convertedMaps,
      );
      map.set(plainKey, plainItem);
    }
    return map;
  }
  if (isArrowVector(value)) {
    const target = unwrapDictionary(type);
    return Array.from(value, (item, i) =>
      convertInMap(item, arrayItemType(target, i, true), convertedMaps),
    );
  }
  if (isStructRow(value)) {
    const read = readStructRow(value);
    const out = read === value ? { ...value } : read;
    const entries = Object.entries(out);
    for (let i = 0; i < entries.length; i++) {
      const [name, child] = entries[i];
      defineOwnDataProperty(
        out,
        name,
        convertInMap(child, recordChildType(type, name), convertedMaps),
      );
    }
    return out;
  }
  return value;
}

function plainRowForMap(
  record: Record<string, unknown>,
  mapFields: ReadonlyMap<string, DataType>,
  convertedMaps: WeakSet<Map<unknown, unknown>>,
): Record<string, unknown> {
  if (!isObject(record)) {
    return record;
  }
  let out: Record<string, unknown> | undefined;
  if (!isPlainRecord(record as unknown) && isStructRow(record)) {
    const read = readStructRow(record);
    out = read === record ? { ...record } : read;
  }
  const source = out ?? record;
  const entries = Object.entries(source);
  let changed = false;
  const resolved: [string, unknown][] = new Array(entries.length);
  for (let i = 0; i < entries.length; i++) {
    const [name, value] = entries[i];
    const plain = plainValueForMap(value, mapFields.get(name), convertedMaps);
    if (plain !== value) {
      changed = true;
    }
    resolved[i] = [name, plain];
  }
  if (out !== undefined) {
    for (const [name, plain] of resolved) {
      defineOwnDataProperty(out, name, plain);
    }
    return out;
  }
  return changed ? createRecordSnapshot(source, resolved) : record;
}

function plainRecords(
  data: Array<Record<string, unknown>>,
  mapFields?: ReadonlyMap<string, DataType>,
  convertedMaps?: WeakSet<Map<unknown, unknown>>,
): Array<Record<string, unknown>> {
  if (mapFields !== undefined && convertedMaps !== undefined) {
    const length = data.length;
    const raw = new Array<Record<string, unknown>>(length);
    for (let i = 0; i < length; i++) {
      raw[i] = data[i];
    }
    let changed = false;
    const out = new Array<Record<string, unknown>>(length);
    for (let i = 0; i < length; i++) {
      const record = raw[i];
      const plain = plainRowForMap(record, mapFields, convertedMaps);
      if (plain !== record) {
        changed = true;
      }
      out[i] = plain;
    }
    return changed ? out : data;
  }
  let out: Array<Record<string, unknown>> | undefined;
  for (const [row, record] of data.entries()) {
    const plain = plainRecord(record);
    if (plain !== record) {
      out ??= [...data];
      out[row] = plain;
    }
  }
  return out ?? data;
}

/**
 * Whether a record sets `key`.  Inherited keys count, except those that come
 * from `Object.prototype` or from the methods of Arrow's rows, which every
 * record would otherwise appear to set: a record without a `constructor` field
 * would get the `Object` function.
 */
function hasField(record: object, key: string): boolean {
  let owner: object | null = record;
  while (owner !== null && !Object.hasOwn(owner, key)) {
    owner = Object.getPrototypeOf(owner);
  }
  if (owner === null || owner === Object.prototype) {
    return false;
  }
  // The prototype of Arrow's rows is the one with an empty parent.
  return (
    owner === record ||
    (owner as Record<symbol, unknown>)[Symbol.for("parent")] !== null
  );
}

function valueAtPath(datum: Record<string, unknown>, path: string[]): unknown {
  let current: unknown = datum;
  for (const key of path) {
    if (current == null) {
      return null;
    }
    if (isPlainMap(current)) {
      if (current.has(key)) {
        current = current.get(key);
      } else {
        return undefined;
      }
    } else if (isObject(current) && hasField(current, key)) {
      current = current[key];
    } else {
      return undefined;
    }
  }
  return current;
}

/**
 * Replaces the values a record leaves out with null.  Arrow's builder would
 * store 0, "" or false for them, so a non-nullable column would silently
 * receive made-up data instead of being rejected.
 *
 * Not replaced are the children of a struct that is itself left out, and
 * vectors, for which the builder already throws.
 */
function nullsForMissingValues(
  values: unknown[],
  data: Record<string, unknown>[],
  field: Field,
  path: string[],
): unknown[] {
  if (isFixedSizeList(field.type)) {
    return values;
  }
  return values.map((value, row) =>
    value === undefined && valueAtPath(data[row], path) !== undefined
      ? null
      : value,
  );
}

function transposeData(
  data: Record<string, unknown>[],
  field: Field,
  path: string[] = [],
  trusted?: ReadonlySet<DataType>,
  hidden?: boolean[],
): Vector {
  const valuesPath = [...path, field.name];
  if (isBlobField(field) && field.type instanceof Struct) {
    const blobRows = data.map((datum) =>
      coerceBlobValue(valueAtPath(datum, valuesPath), field),
    );
    const childVectors = field.type.children.map((child) => {
      const values = blobRows.map((row) =>
        row == null ? null : (row[child.name as keyof typeof row] ?? null),
      );
      return makeVector(values, child.type, undefined, child.nullable);
    });
    const nullCount = blobRows.filter((row) => row === null).length;
    const structData = makeData({
      type: field.type,
      length: blobRows.length,
      nullCount,
      nullBitmap:
        nullCount > 0
          ? arrowUtil.packBools(blobRows.map((row) => row !== null))
          : undefined,
      children: childVectors.map((v) => v.data[0]),
    });
    return arrowMakeVector(structData);
  }
  if (
    (isList(field.type) || isLargeList(field.type)) &&
    containsBlobField(field.type.children[0])
  ) {
    return transposeListData(data, field, valuesPath);
  }
  const values = data.map((datum) => valueAtPath(datum, valuesPath));
  if (field.type instanceof Struct) {
    const childFields = field.type.children;
    // A left-out struct is null if its required fields would otherwise hold 0,
    // "" or false.  Not so below a required struct that is itself left out:
    // that would hide the missing values from the check that rejects them.
    const leftOutIsNull = field.nullable && hasRequiredLeaf(field);
    const valid = values.map(
      (value, row) =>
        value !== null &&
        !(
          value === undefined &&
          leftOutIsNull &&
          (hidden?.[row] || valueAtPath(data[row], path) !== undefined)
        ),
    );
    const hiddenRows = valid.map((isValid, row) => !isValid || !!hidden?.[row]);
    const childVectors = childFields.map((child) => {
      return transposeData(data, child, valuesPath, undefined, hiddenRows);
    });
    const nullCount = valid.filter((isValid) => !isValid).length;
    const structData = makeData({
      type: field.type,
      length: values.length,
      nullCount,
      nullBitmap: nullCount > 0 ? arrowUtil.packBools(valid) : undefined,
      children: childVectors.map((v) => v.data[0]),
    });
    return arrowMakeVector(structData);
  } else {
    let leaves = nullsForMissingValues(values, data, field, path);
    // A boolean builder accepts undefined. A filler would only stop Arrow from
    // rejecting a batch without any boolean.
    if (hidden !== undefined && !field.nullable && !isBool(field.type)) {
      const filler = fillerValue(field.type) ?? undefined;
      leaves = leaves.map((value, row) =>
        value === undefined && hidden[row] ? filler : value,
      );
    }
    return makeVector(
      leaves,
      field.type,
      undefined,
      field.nullable,
      path.length === 0 && trusted?.has(field.type) === true,
      valuesPath.join("."),
    );
  }
}

/**
 * Prepares one element of a list that holds blobs.  Structs may be objects,
 * Maps or arrays.  A nullable value they leave out becomes null, as in lists
 * without blobs.  Otherwise a left-out struct would be stored as a struct whose
 * fields hold null, 0, "" or false.
 */
function normalizeBlobStructValue(value: unknown, field: Field): unknown {
  if (value === undefined && field.nullable) {
    return null;
  }
  if (value == null || isBlobField(field)) {
    return value;
  }
  if (field.type instanceof Struct) {
    if (Array.isArray(value)) {
      const obj: Record<string, unknown> = Object.create(null);
      for (const [index, child] of field.type.children.entries()) {
        if (index < value.length || child.nullable) {
          obj[child.name] = normalizeBlobStructValue(value[index], child);
        }
      }
      return obj;
    }
    if (utilTypes.isMap(value)) {
      const obj: Record<string, unknown> = Object.create(null);
      for (const child of field.type.children) {
        if (value.has(child.name) || child.nullable) {
          obj[child.name] = normalizeBlobStructValue(
            value.get(child.name),
            child,
          );
        }
      }
      return obj;
    }
    if (isObject(value)) {
      let out: Record<string, unknown> | undefined;
      for (const child of field.type.children) {
        const present = hasField(value, child.name);
        if (!present && !child.nullable) {
          continue;
        }
        const current = present ? value[child.name] : undefined;
        const normalized = normalizeBlobStructValue(current, child);
        if (normalized !== current) {
          out ??= copyStructRecord(value, field.type.children);
          out[child.name] = normalized;
        }
      }
      return out ?? value;
    }
  }
  if (
    (isList(field.type) || isLargeList(field.type)) &&
    Array.isArray(value) &&
    containsBlobField(field.type.children[0])
  ) {
    const child = field.type.children[0];
    let out: unknown[] | undefined;
    for (const [index, element] of value.entries()) {
      const normalized = normalizeBlobStructValue(element, child);
      if (normalized !== element) {
        out ??= [...value];
        out[index] = normalized;
      }
    }
    return out ?? value;
  }
  return value;
}

function transposeListData(
  data: Record<string, unknown>[],
  field: Field,
  valuesPath: string[],
): Vector {
  const listType = field.type as List;
  const childField = listType.children[0];
  const lists = data.map((datum) => valueAtPath(datum, valuesPath));
  const flattened: Record<string, unknown>[] = [];
  const validity: boolean[] = [];
  const offsets: number[] = [0];

  for (const list of lists) {
    if (list == null) {
      validity.push(false);
      offsets.push(flattened.length);
      continue;
    }
    if (!Array.isArray(list)) {
      throw new Error(`expected an array for list field '${field.name}'`);
    }
    validity.push(true);
    for (const element of list) {
      flattened.push({
        [childField.name]: normalizeBlobStructValue(element, childField),
      });
    }
    offsets.push(flattened.length);
  }

  const childVector = transposeData(flattened, childField, []);
  const nullCount = validity.filter((valid) => !valid).length;
  const valueOffsets = isLargeList(listType)
    ? BigInt64Array.from(offsets, BigInt)
    : Int32Array.from(offsets);
  return arrowMakeVector(
    makeData({
      type: listType,
      length: lists.length,
      nullCount,
      nullBitmap: nullCount > 0 ? arrowUtil.packBools(validity) : undefined,
      valueOffsets: valueOffsets as unknown as Int32Array,
      child: childVector.data[0],
    }),
  );
}

/**
 * Create an empty Arrow table with the provided schema
 */
export function makeEmptyTable(
  schema: SchemaLike,
  metadata?: Map<string, string>,
): ArrowTable {
  return makeArrowTable([], { schema }, metadata);
}

/**
 * Helper function to convert Array<Array<any>> to a variable sized list array
 */
// @ts-expect-error (Vector<unknown> is not assignable to Vector<any>)
function makeListVector(lists: unknown[][]): Vector<unknown> {
  if (lists.length === 0 || lists[0].length === 0) {
    throw Error("Cannot infer list vector from empty array or empty list");
  }
  const sampleList = lists[0];
  // biome-ignore lint/suspicious/noExplicitAny: skip
  let inferredType: any;
  try {
    const sampleVector = makeVector(sampleList);
    inferredType = sampleVector.type;
  } catch (error: unknown) {
    // eslint-disable-next-line @typescript-eslint/restrict-template-expressions
    throw Error(`Cannot infer list vector.  Cannot infer inner type: ${error}`);
  }

  const listBuilder = makeBuilder({
    type: new List(new Field("item", inferredType, true)),
  });
  for (const list of lists) {
    listBuilder.append(list);
  }
  return listBuilder.finish().toVector();
}

/**
 * True for a timestamp or date and for a list, large list, struct, or map
 * containing timestamps or dates at any depth.
 */
function holdsTimestamps(type: DataType, includeDates = true): boolean {
  return (
    DataType.isTimestamp(type) ||
    (includeDates && DataType.isDate(type)) ||
    ((isList(type) || isLargeList(type)) &&
      holdsTimestamps(type.children[0].type, includeDates)) ||
    // Keep existing date32/date64 coercions in fixed-size lists.
    (isFixedSizeList(type) && holdsTimestamps(type.children[0].type, false)) ||
    (DataType.isStruct(type) &&
      type.children.some((child) =>
        holdsTimestamps(child.type, includeDates),
      )) ||
    (DataType.isMap(type) &&
      holdsTimestamps(type.children[0].type, includeDates))
  );
}

const MILLIS_PER_DAY = 86_400_000;

/** Convert and range-check a date before either Arrow writer stores it. */
function checkedDateTicks(value: unknown, type: Date_): number | bigint {
  const days = type.unit === DateUnit.DAY;
  let millis: number | bigint;
  if (utilTypes.isDate(value)) {
    millis = value.getTime();
    if (Number.isNaN(millis)) {
      throw new Error("Cannot store an Invalid Date in a date column");
    }
  } else if (typeof value === "number" && Number.isInteger(value)) {
    millis = value;
  } else if (typeof value === "bigint" && !days) {
    millis = value;
  } else {
    const shown =
      typeof value === "string" ? JSON.stringify(value) : String(value);
    throw new Error(
      `Cannot store ${shown} in a date column: expected a Date or ` +
        "integer epoch milliseconds",
    );
  }
  if (days) {
    const day = Math.floor((millis as number) / MILLIS_PER_DAY);
    if (day < -(2 ** 31) || day >= 2 ** 31) {
      throw new Error(`Date ${millis} ms is out of range for a date32 column`);
    }
    return day;
  }

  const ms = BigInt(millis);
  if (ms !== BigInt.asIntN(64, ms)) {
    throw new Error(`Date ${ms} ms is out of range for a date64 column`);
  }
  return ms;
}

/**
 * Build a date vector by writing the days (date32) or milliseconds (date64)
 * directly.
 *
 * A value must be a Date, integer epoch milliseconds or (for date64) a
 * bigint of epoch milliseconds.  Arrow's own builder stores anything else
 * in a date32 column as 1970-01-01 without an error: a string such as
 * "2024-01-02", an Invalid Date, NaN or a fraction.  Arrow 15 also rounds
 * dates before 1970 toward zero: a date32 is a day late unless the Date is
 * at midnight, and a date64 comes back about 49.7 days late (like
 * timestamps, see `makeSignedTimestampVector`).  A Date that is not at
 * midnight UTC is stored as its UTC day, as in newer Arrow versions.
 */
function makeDateVector(values: unknown[], type: Date_): Vector {
  const days = type.unit === DateUnit.DAY;
  const data = days
    ? new Int32Array(values.length)
    : new BigInt64Array(values.length);
  const validity: boolean[] = [];
  for (const [i, value] of values.entries()) {
    if (value === null || value === undefined) {
      validity.push(false);
      continue;
    }
    const ticks = checkedDateTicks(value, type);
    if (data instanceof Int32Array) {
      data[i] = ticks as number;
    } else {
      data[i] = ticks as bigint;
    }
    validity.push(true);
  }
  const nullCount = validity.filter((valid) => !valid).length;
  return arrowMakeVector(
    makeData({
      type,
      length: values.length,
      nullCount,
      nullBitmap: nullCount > 0 ? arrowUtil.packBools(validity) : undefined,
      // Arrow 15 and 16 type the date64 buffer as Int32Array; same bytes.
      data: data as unknown as Date_["TArray"],
    }),
  );
}

/** Convert integer epoch milliseconds to the unit of a timestamp column. */
function millisToTimestampUnit(millis: number, unit: TimeUnit): bigint {
  switch (unit) {
    case TimeUnit.SECOND:
      return BigInt(Math.floor(millis / 1000));
    case TimeUnit.MILLISECOND:
      return BigInt(millis);
    case TimeUnit.MICROSECOND:
      return BigInt(millis) * 1_000n;
    case TimeUnit.NANOSECOND:
      return BigInt(millis) * 1_000_000n;
  }
}

/** Check the range of a timestamp before a signed 64-bit write can wrap it. */
function checkTimestampRange(ticks: bigint, type: Timestamp): void {
  if (ticks !== BigInt.asIntN(64, ticks)) {
    throw new RangeError(
      `Timestamp value ${ticks} is out of range for ${type}`,
    );
  }
}

/** Return exact ticks for values the signed writer supports directly. */
function checkedTimestampTicks(
  value: unknown,
  type: Timestamp,
): bigint | undefined {
  let ticks: bigint;
  if (utilTypes.isDate(value)) {
    const time = value.getTime();
    if (Number.isNaN(time)) {
      throw new Error("Cannot store an Invalid Date in a timestamp column");
    }
    ticks = millisToTimestampUnit(time, type.unit);
  } else if (typeof value === "bigint" && type.unit === TimeUnit.MILLISECOND) {
    ticks = value;
  } else if (typeof value === "number" && Number.isInteger(value)) {
    ticks = millisToTimestampUnit(value, type.unit);
  } else {
    // Arrow converts fractional milliseconds. Only its microsecond and
    // nanosecond conversions can overflow for a finite fractional number.
    if (typeof value === "number" && Number.isFinite(value)) {
      if (
        type.unit === TimeUnit.MICROSECOND ||
        type.unit === TimeUnit.NANOSECOND
      ) {
        const scale = type.unit === TimeUnit.MICROSECOND ? 1_000 : 1_000_000;
        checkTimestampRange(BigInt(Math.trunc(value * scale)), type);
      }
    }
    return undefined;
  }
  checkTimestampRange(ticks, type);
  return ticks;
}

/**
 * @internal
 * Build a timestamp vector by writing the 64-bit values directly.
 *
 * Arrow's own builder has three problems with Dates and epoch milliseconds:
 *  - Arrow 15 rounds the high 32 bits of a negative timestamp toward zero, so
 *    a date before 1970 comes back 2^32 units (about 49.7 days for ms) late.
 *  - Nanoseconds are computed as a double, which is too imprecise for current
 *    dates: the stored value is off by up to 128 ns.
 *  - Arrow 17 and later throw for a second column unless the value is a whole
 *    second.  Here it is rounded down, like in `Table.update`.
 * The bytes written here are the same in every supported Arrow version.
 *
 * Fractional milliseconds use Arrow's conversion for that element only.
 * Other unsupported inputs still defer to Arrow's builder.
 */
export function makeSignedTimestampVector(
  values: unknown[],
  type: Timestamp,
): Vector | undefined {
  const data = new BigInt64Array(values.length);
  const validity: boolean[] = [];
  let useArrowBuilder = false;
  let fractionalRows: number[] | undefined;
  for (const [i, value] of values.entries()) {
    if (value === null || value === undefined) {
      validity.push(false);
      continue;
    }
    const ticks = checkedTimestampTicks(value, type);
    if (ticks !== undefined) {
      data[i] = ticks;
    } else if (typeof value === "number" && Number.isFinite(value)) {
      fractionalRows ??= [];
      fractionalRows.push(i);
    } else {
      useArrowBuilder = true;
    }
    validity.push(true);
  }
  if (useArrowBuilder) {
    return undefined;
  }
  const nullCount = validity.filter((valid) => !valid).length;
  const vector = arrowMakeVector(
    makeData({
      type,
      length: values.length,
      nullCount,
      nullBitmap: nullCount > 0 ? arrowUtil.packBools(validity) : undefined,
      // Arrow 15 and 16 type this buffer as Int32Array; same bytes.
      data: data as unknown as Timestamp["TArray"],
    }),
  );
  if (fractionalRows !== undefined) {
    for (const i of fractionalRows) vector.set(i, values[i] as number);
  }
  return vector;
}

/**
 * Build a container (List, LargeList, FixedSizeList, Struct, or Map) that holds
 * timestamps or dates so its leaf items go through `makeSignedTimestampVector`
 * or `makeDateVector`; Arrow's own container builders would skip them.
 *
 * Returns undefined when an input has an unexpected JS container shape so the
 * caller can leave those inputs to Arrow as before.
 */
function makeTimestampContainerVector(
  values: unknown[],
  type: DataType,
  column?: string,
  validate = true,
): Vector | undefined {
  if (validate) {
    if (isFixedSizeList(type) || holdsFixedSizeList(type)) {
      for (const [row, value] of values.entries()) {
        checkNestedFixedSizeLists(value, type, column, row);
      }
    }
    if (holdsFixedSizeBinary(type)) {
      for (const [row, value] of values.entries()) {
        checkFixedSizeBinaryWidths(value, type, column, row);
      }
    }
    if (holdsCheckedValues(type)) {
      for (const [row, value] of values.entries()) {
        checkArrowBuilderValues(value, type, column, row);
      }
    }
  }

  if (isList(type) || isLargeList(type) || isFixedSizeList(type)) {
    const childField = type.children[0];
    const flattened: unknown[] = [];
    const validity: boolean[] = [];
    const offsets = [0];
    for (const value of values) {
      if (value === null || value === undefined) {
        validity.push(false);
        // A null fixed-size list still occupies its full stride in the child.
        if (isFixedSizeList(type)) {
          for (let i = 0; i < type.listSize; i++) flattened.push(null);
        }
      } else if (
        Array.isArray(value) ||
        (ArrayBuffer.isView(value) && !utilTypes.isDataView(value))
      ) {
        validity.push(true);
        if (isFixedSizeList(type)) {
          const items = value as ArrayLike<unknown>;
          for (let i = 0; i < type.listSize; i++) flattened.push(items[i]);
        } else {
          for (const item of value as Iterable<unknown>) flattened.push(item);
        }
      } else {
        return undefined;
      }
      if (!isFixedSizeList(type)) offsets.push(flattened.length);
    }
    // List builders treat undefined as null even for non-nullable children.
    const child = makeTimestampChildVector(flattened, childField.type);
    const nullCount = validity.filter((valid) => !valid).length;
    const props = {
      length: values.length,
      nullCount,
      nullBitmap: nullCount > 0 ? arrowUtil.packBools(validity) : undefined,
      child: child.data[0],
    };
    if (isFixedSizeList(type)) {
      return arrowMakeVector(makeData({ type, ...props }));
    }
    const valueOffsets = isLargeList(type)
      ? (BigInt64Array.from(offsets, BigInt) as unknown as Int32Array)
      : Int32Array.from(offsets);
    return arrowMakeVector(
      makeData({
        type: type as List,
        ...props,
        valueOffsets,
      }),
    );
  }

  if (DataType.isStruct(type)) {
    const childFields = type.children;
    const childValues: unknown[][] = childFields.map(() => []);
    const validity: boolean[] = [];
    for (const value of values) {
      if (value === null || value === undefined) {
        validity.push(false);
        for (const col of childValues) col.push(null);
      } else if (Array.isArray(value)) {
        validity.push(true);
        for (const [index, col] of childValues.entries()) {
          col.push(index < value.length ? value[index] : null);
        }
      } else if (isPlainMap(value)) {
        validity.push(true);
        for (const [index, child] of childFields.entries()) {
          childValues[index].push(
            value.has(child.name) ? value.get(child.name) : null,
          );
        }
      } else if (isObject(value)) {
        validity.push(true);
        for (const [index, child] of childFields.entries()) {
          childValues[index].push(
            hasField(value, child.name) ? value[child.name] : null,
          );
        }
      } else {
        return undefined;
      }
    }
    const childVectors = childFields.map((child, index) =>
      makeTimestampChildVector(childValues[index], child.type),
    );
    const nullCount = validity.filter((valid) => !valid).length;
    return arrowMakeVector(
      makeData({
        type,
        length: values.length,
        nullCount,
        nullBitmap: nullCount > 0 ? arrowUtil.packBools(validity) : undefined,
        children: childVectors.map((v) => v.data[0]),
      }),
    );
  }

  if (DataType.isMap(type)) {
    const entriesField = type.children[0];
    const entriesType = entriesField.type as Struct;
    const [keyField, valueField] = entriesType.children;
    const keys: unknown[] = [];
    const vals: unknown[] = [];
    const validity: boolean[] = [];
    const offsets = [0];
    for (const value of values) {
      if (value === null || value === undefined) {
        validity.push(false);
      } else if (utilTypes.isMap(value)) {
        validity.push(true);
        for (const [k, v] of value) {
          keys.push(k);
          vals.push(v);
        }
      } else if (isObject(value)) {
        validity.push(true);
        checkNumberMapKeys(value, keyField.type);
        for (const [k, v] of Object.entries(value)) {
          keys.push(k);
          vals.push(v);
        }
      } else {
        return undefined;
      }
      offsets.push(keys.length);
    }
    const keyVector = makeTimestampChildVector(keys, keyField.type);
    const valueVector = makeTimestampChildVector(vals, valueField.type);
    const entriesData = makeData({
      type: entriesType,
      length: keys.length,
      nullCount: 0,
      children: [keyVector.data[0], valueVector.data[0]],
    });
    const nullCount = validity.filter((valid) => !valid).length;
    return arrowMakeVector(
      makeData({
        type,
        length: values.length,
        nullCount,
        nullBitmap: nullCount > 0 ? arrowUtil.packBools(validity) : undefined,
        valueOffsets: Int32Array.from(offsets),
        child: entriesData,
      }),
    );
  }

  return undefined;
}

function makeTimestampChildVector(values: unknown[], type: DataType): Vector {
  if (
    holdsTimestamps(type) &&
    !DataType.isTimestamp(type) &&
    !DataType.isDate(type)
  ) {
    const vector = makeTimestampContainerVector(values, type, undefined, false);
    if (vector !== undefined) {
      return vector;
    }
  }
  return makeVector(values, type, undefined, true);
}

/**
 * The bit width of the integers that store a value of `type`, for integer,
 * time and duration types; undefined for other types.
 */
function integerBitWidth(type: DataType): number | undefined {
  if (DataType.isInt(type) || DataType.isTime(type)) {
    return type.bitWidth;
  }
  if (DataType.isDuration(type)) {
    return 64;
  }
  return undefined;
}

/**
 * Check the property names of a plain object given for a map with number keys.
 * The names are text.  Arrow's builders read one that is not a number as 0 or
 * NaN, and wrap one that is out of range: 300 in an Int8 key is stored as 44.
 */
function checkNumberMapKeys(
  value: Record<string, unknown>,
  keyType: DataType,
): void {
  const type = unwrapDictionary(keyType) ?? keyType;
  if (
    !DataType.isTimestamp(type) &&
    !DataType.isFloat(type) &&
    integerBitWidth(type) === undefined
  ) {
    return;
  }
  for (const name of Object.keys(value)) {
    if (!isNumberMapKey(name, type)) {
      throw new TypeError(
        `Cannot use the object key ${JSON.stringify(name)} in a map with ${type} keys. ` +
          "Pass a Map whose keys have that type",
      );
    }
  }
}

function isNumberMapKey(name: string, type: DataType): boolean {
  if (name.trim() === "") {
    return false;
  }
  const number = Number(name);
  if (DataType.isFloat(type)) {
    return !Number.isNaN(number) || name.trim() === "NaN";
  }
  if (DataType.isTimestamp(type) && type.unit !== TimeUnit.MILLISECOND) {
    // Epoch milliseconds, which Arrow scales to the unit.
    if (!Number.isFinite(number)) {
      return false;
    }
    checkedTimestampTicks(number, type);
    return true;
  }
  const bitWidth = integerBitWidth(type) ?? 64;
  let integer: bigint;
  try {
    // Arrow reads names of 64-bit keys with BigInt and others with Number.
    integer = BigInt(bitWidth === 64 ? name : number);
  } catch {
    if (!DataType.isTimestamp(type) || !Number.isInteger(number)) {
      return false;
    }
    // Before version 17, Arrow reads names of timestamps with Number, also
    // "1e3" and "1.0".  Later versions throw their own error for those.
    integer = BigInt(number);
  }
  const wrap =
    DataType.isInt(type) && !type.isSigned ? BigInt.asUintN : BigInt.asIntN;
  return wrap(bitWidth, integer) === integer;
}

/** Decimal text such as "-1.25", ".5" or "5.", or with an exponent: "1e-7". */
const DECIMAL_TEXT = /^([+-]?)(?=\.?\d)(\d*)(?:\.(\d*))?(?:e([+-]?\d+))?$/i;

/**
 * Returns a function that converts a number, bigint or string to the words
 * Arrow stores for a decimal: the value times 10^scale as a little-endian two's
 * complement integer.  Digits beyond the scale are rounded half away from zero,
 * like the core does when it casts text to a decimal.
 *
 * Typed arrays, such as the decimals a query returns, already hold those words
 * and are returned as they are.
 */
function decimalConverter(type: Decimal): (value: unknown) => unknown {
  const { bitWidth, precision, scale } = type;
  const name = `Decimal${bitWidth}(${precision}, ${scale})`;
  const maxDecimal = 10n ** BigInt(precision) - 1n;
  const maxInteger = 2n ** BigInt(bitWidth - 1) - 1n;
  const max = maxDecimal < maxInteger ? maxDecimal : maxInteger;
  return (value) => {
    if (
      value === null ||
      value === undefined ||
      // Arrow's DecimalBigNum is a Uint32Array.
      (ArrayBuffer.isView(value) && !utilTypes.isDataView(value))
    ) {
      return value;
    }
    let text = "";
    if (typeof value === "string") {
      text = value.trim();
    } else if (typeof value === "number" || typeof value === "bigint") {
      // The shortest text of a number: 1.005 stays 1.005, while scaling the
      // binary value would give 100.49999999999999.
      text = String(value);
    }
    const match = DECIMAL_TEXT.exec(text);
    if (match === null) {
      const shown =
        typeof value === "string" ? JSON.stringify(value) : String(value);
      throw new TypeError(`Cannot convert ${shown} to ${name}`);
    }
    const [, sign, whole, fraction = "", exponent = "0"] = match;
    const digits = (whole + fraction).replace(/^0+/, "");
    // The number of digits before the point once the value is scaled.
    const kept = digits.length - fraction.length + Number(exponent) + scale;
    let unscaled = 0n;
    if (digits !== "" && kept >= 0) {
      // Check the digit count first, so a huge exponent allocates nothing.
      if (kept <= precision) {
        unscaled = BigInt(digits.slice(0, kept).padEnd(kept, "0"));
        if (digits.charAt(kept) >= "5") {
          unscaled += 1n;
        }
      }
      if (kept > precision || unscaled > max) {
        throw new RangeError(`${text} does not fit in ${name}`);
      }
    }
    let bits = BigInt.asUintN(bitWidth, sign === "-" ? -unscaled : unscaled);
    const words = new Uint32Array(bitWidth / 32);
    for (let i = 0; i < words.length; i++) {
      words[i] = Number(bits & 0xffffffffn);
      bits >>= 32n;
    }
    return words;
  };
}

/**
 * Round a number to the nearest Float16 value, ties to even.
 *
 * Arrow stores exact Float16 values correctly, but it stores wrong values for
 * other numbers (apache/arrow-js#571).  `Math.f16round` needs Node.js 24.
 */
function roundToFloat16(value: number): number {
  const abs = Math.abs(value);
  if (value === 0 || !(abs < 65520)) {
    // Zero keeps its sign, NaN stays NaN and the rest becomes infinite.
    return value === 0 ? value : value * Infinity;
  }
  let rounded: number;
  if (abs < 2 ** -14) {
    // The sum has no bits below 2 ** -24, the smallest Float16.
    rounded = abs + 2 ** 28 - 2 ** 28;
  } else {
    // Dekker's split: keeps the upper 11 of the 53 bits.
    const scaled = abs * (2 ** 42 + 1);
    rounded = scaled - (scaled - abs);
  }
  return value < 0 ? -rounded : rounded;
}

function isFloat16(type: DataType): boolean {
  return DataType.isFloat(type) && type.precision === Precision.HALF;
}

function toFloat16(value: unknown): unknown {
  return value === null || value === undefined
    ? value
    : roundToFloat16(Number(value));
}

/** Like `toFloat16`, but keeps bigints, which Arrow rejects in float vectors. */
function toFloat16Item(value: unknown): unknown {
  return typeof value === "bigint" ? value : toFloat16(value);
}

/**
 * Returns a function that converts the numbers in a value of type `type` to
 * the JS type Arrow's builder needs: bigint for 64-bit integer columns and
 * number for the others.  Time and duration columns are stored as integers,
 * so they are converted the same way.  Float columns get numbers, so a bigint
 * (for example an Int64 value read back from a table) can be written to them.
 * Float16 columns also get their numbers rounded, see `roundToFloat16`.
 * Decimal columns get the words of the decimal, see `decimalConverter`.
 * Numbers inside lists, maps and structs are included, but not the items of
 * Float32 and Float64 vectors (fixed-size lists of floats).
 * Binary columns get a view of an ArrayBuffer, which has no length or items.
 *
 * Returns undefined when the type holds no numbers or bytes.
 */
function numberConverter(
  type: DataType,
): ((value: unknown) => unknown) | undefined {
  if (isFloat16(type)) {
    return toFloat16;
  }
  if (DataType.isDictionary(type)) {
    return isFloat16(type.dictionary)
      ? toFloat16Item
      : numberConverter(type.dictionary);
  }
  if (DataType.isFloat(type)) {
    return (value) => (typeof value === "bigint" ? Number(value) : value);
  }
  if (DataType.isDecimal(type)) {
    return decimalConverter(type);
  }
  if (isBytesType(type)) {
    return (value) =>
      utilTypes.isAnyArrayBuffer(value) ? new Uint8Array(value) : value;
  }
  const bitWidth = integerBitWidth(type);
  if (bitWidth !== undefined) {
    return bitWidth === 64
      ? // wrap in BigInt to avoid bug: https://github.com/apache/arrow/issues/40051
        (value) => (typeof value === "number" ? BigInt(value) : value)
      : // Similarly, bigint isn't supported for 16 or 32-bit ints.
        (value) => (typeof value === "bigint" ? Number(value) : value);
  }
  if (isList(type) || isLargeList(type) || isFixedSizeList(type)) {
    const childType = (type as List).children[0].type;
    if (
      isFixedSizeList(type) &&
      DataType.isFloat(childType) &&
      !isFloat16(childType)
    ) {
      // These vectors are left to the vector fast path, which reads each
      // element once and keeps Arrow's handling of bigint elements.
      return undefined;
    }
    const convert =
      isFixedSizeList(type) && isFloat16(childType)
        ? toFloat16Item
        : numberConverter(childType);
    if (convert === undefined) {
      return undefined;
    }
    let unwrappedChild = childType;
    while (DataType.isDictionary(unwrappedChild)) {
      unwrappedChild = unwrappedChild.dictionary;
    }
    const childIsDecimal = DataType.isDecimal(unwrappedChild);
    return (value) => {
      if (Array.isArray(value)) {
        // Most arrays need no change: keep them instead of copying every one.
        return value.some((item) => !Object.is(convert(item), item))
          ? value.map((item) => convert(item))
          : value;
      }
      if (ArrayBuffer.isView(value) && !utilTypes.isDataView(value)) {
        // All items of a typed array have the same JS type, so the first one
        // shows whether they need converting.
        const items = value as unknown as ArrayLike<unknown>;
        if (
          (convert === toFloat16 || convert === toFloat16Item) &&
          typeof items[0] === "number"
        ) {
          return typedArrayTag(value) === "Float16Array"
            ? value
            : new Float64Array(items as ArrayLike<number>).map(roundToFloat16);
        }
        if (
          items.length > 0 &&
          childIsDecimal &&
          utilTypes.isUint32Array(value)
        ) {
          // The words of one decimal, such as one that a query returned.
          throw new TypeError(
            "Cannot use a single decimal as a list of decimals. Put it in an array",
          );
        }
        return items.length === 0 || Object.is(convert(items[0]), items[0])
          ? value
          : Array.from(items, (item) => convert(item));
      }
      return value;
    };
  }
  if (DataType.isStruct(type)) {
    const children = type.children.map((child) => ({
      name: child.name,
      convert: numberConverter(child.type),
    }));
    const hasChildConverter = children.some(
      ({ convert }) => convert !== undefined,
    );
    const hasProtoChild = children.some(({ name }) => name in Object.prototype);
    return (value) => {
      if (Array.isArray(value)) {
        if (!hasChildConverter) {
          return value;
        }
        let changed = false;
        const next = value.map((item, index) => {
          const convert = children[index]?.convert;
          if (convert === undefined) {
            return item;
          }
          const converted = convert(item);
          if (!Object.is(converted, item)) {
            changed = true;
          }
          return converted;
        });
        return changed ? next : value;
      }
      if (isPlainMap(value)) {
        if (!hasChildConverter && value instanceof Map) {
          return value;
        }
        return new Map(
          children.map(({ name, convert }) => [
            name,
            convert === undefined ? value.get(name) : convert(value.get(name)),
          ]),
        );
      }
      if ((!hasChildConverter && !hasProtoChild) || !isObject(value)) {
        return value;
      }
      // Read every field with hasField so omitted fields named like
      // Object.prototype members stay undefined instead of leaking prototype
      // methods into Arrow's StructBuilder, while keeping inherited fields from
      // non-Object.prototype prototypes (e.g. StructRow).  A null-prototype
      // object populated via setOwnProperty also preserves a __proto__ field.
      const converted: Record<string, unknown> = Object.create(null);
      for (const { name, convert } of children) {
        const raw = hasField(value, name) ? value[name] : undefined;
        setOwnProperty(
          converted,
          name,
          convert === undefined ? raw : convert(raw),
        );
      }
      return converted;
    };
  }
  if (DataType.isMap(type)) {
    const [key, item] = type.children[0].type.children;
    const convertKey = numberConverter(key.type);
    const convertItem = numberConverter(item.type);
    return (value) => {
      if (!utilTypes.isMap(value) && !isObject(value)) {
        return value;
      }
      if (!utilTypes.isMap(value)) {
        checkNumberMapKeys(value, key.type);
      }
      if (convertKey === undefined && convertItem === undefined) {
        if (!utilTypes.isMap(value) || value instanceof Map) {
          return value;
        }
        const copied = new Map<unknown, unknown>();
        for (const [k, v] of value as Iterable<[unknown, unknown]>) {
          if (copied.has(k)) {
            throw new Error(
              "Cannot convert a map with a duplicate key to a Map. " +
                "Pass an Arrow table to keep every entry.",
            );
          }
          copied.set(k, v);
        }
        return copied;
      }
      const entries = utilTypes.isMap(value) ? value : Object.entries(value);
      const converted = new Map<unknown, unknown>();
      for (const [k, v] of entries) {
        const nextKey = convertKey === undefined ? k : convertKey(k);
        if (converted.has(nextKey)) {
          throw new Error(
            "Cannot convert a map whose keys collide after type conversion. " +
              "Pass an Arrow table to keep every entry.",
          );
        }
        converted.set(nextKey, convertItem === undefined ? v : convertItem(v));
      }
      return converted;
    };
  }
  return undefined;
}

/** Helper function to convert an Array of JS values to an Arrow Vector */
function makeVector(
  values: unknown[],
  type?: DataType,
  stringAsDictionary?: boolean,
  nullable?: boolean,
  recordColumn = false,
  column?: string,
  // biome-ignore lint/suspicious/noExplicitAny: skip
): Vector<any> {
  if (type !== undefined) {
    // Convert undefined values to null for nullable fields
    if (nullable) {
      values = values.map((v) => (v === undefined ? null : v));
    }

    // workaround for: https://github.com/apache/arrow-js/issues/68
    if (DataType.isBool(type)) {
      const hasNonNullValue = values.some((v) => v !== null && v !== undefined);
      if (!hasNonNullValue) {
        const nullBitmap = new Uint8Array(Math.ceil(values.length / 8));
        const data = makeData({
          type: type,
          length: values.length,
          nullCount: values.length,
          nullBitmap,
        });
        return arrowMakeVector(data);
      }
    }

    if (holdsTimestamps(type)) {
      const vector = DataType.isDate(type)
        ? makeDateVector(values, type)
        : DataType.isTimestamp(type)
          ? makeSignedTimestampVector(values, type)
          : makeTimestampContainerVector(values, type, column);
      if (vector !== undefined) {
        return vector;
      }
    }

    // No need for inference, let Arrow create it
    const convert = numberConverter(type);
    if (convert !== undefined) {
      values = values.map(convert);
    }
    return vectorFromArray(
      values,
      type,
      recordColumn && DataType.isFixedSizeList(type),
      column,
    );
  }
  if (values.length === 0) {
    throw Error(
      "makeVector requires at least one value or the type must be specified",
    );
  }
  const sampleValue = values.find((val) => val !== null && val !== undefined);
  if (sampleValue === undefined) {
    throw Error(
      "makeVector cannot infer the type if all values are null or undefined",
    );
  }
  if (ArrayBuffer.isView(sampleValue) && !utilTypes.isDataView(sampleValue)) {
    const info = typedArrayToArrowType(sampleValue);
    if (info !== undefined) {
      const fslType = new FixedSizeList(
        info.length,
        new Field("item", info.elementType, true),
      );
      return vectorFromArray(values, fslType);
    }
  }
  if (Array.isArray(sampleValue)) {
    // Default Arrow inference doesn't handle list types
    return makeListVector(values as unknown[][]);
  } else if (Buffer.isBuffer(sampleValue)) {
    // Default Arrow inference doesn't handle Buffer
    return vectorFromArray(values, new Binary());
  } else if (
    !(stringAsDictionary ?? false) &&
    (typeof sampleValue === "string" || sampleValue instanceof String)
  ) {
    // If the type is string then don't use Arrow's default inference unless dictionaries are requested
    // because it will always use dictionary encoding for strings
    return vectorFromArray(values, new Utf8());
  } else {
    // Convert a JS array of values to an arrow vector
    return vectorFromArray(values);
  }
}

function isVariableListType(type: DataType | undefined): boolean {
  return type !== undefined && (isList(type) || isLargeList(type));
}

/** Return the first positive element length in a list vector, if any. */
function firstListLength(column: Vector): number | undefined {
  for (let i = 0; i < column.length; i++) {
    if (column.isValid(i)) {
      const value: unknown = column.get(i);
      const length =
        typeof value === "object" && value !== null
          ? (value as { length?: unknown }).length
          : undefined;
      if (typeof length === "number" && length > 0) {
        return length;
      }
    }
  }
  return undefined;
}

/** Cast supplied vectors with Arrow's strict write semantics before merging. */
async function castSuppliedVectors(
  supplied: Vector,
  type: FixedSizeList,
  column: string,
): Promise<Vector> {
  checkFixedSizeListLengths(Array.from(supplied), type.listSize, column);
  const input = new ArrowTable({ [column]: supplied });
  const target = new ArrowTable(new Schema([new Field(column, type, true)]));
  const ipc = (table: ArrowTable) =>
    ipcBuffer(RecordBatchFileWriter.writeAll(table));
  return tableFromIPC(
    castEmbeddingColumn(await ipc(input), await ipc(target)),
  ).getChild(column)!;
}

/** Compute embeddings only for rows that lack a vector. */
async function embedMissingRows<T>(
  source: Vector,
  existing: Vector | undefined,
  embedding: EmbeddingFunction<T>,
  destination?: { type: FixedSizeList; column: string },
) {
  let supplied =
    existing !== undefined && existing.nullCount < existing.length
      ? existing
      : undefined;
  const suppliedType = supplied?.type;
  if (
    suppliedType !== undefined &&
    !isFixedSizeList(suppliedType) &&
    !(destination && (isList(suppliedType) || isLargeList(suppliedType)))
  ) {
    throw new Error(
      "Expected FixedSizeList as datatype for vector field, instead got: " +
        suppliedType,
    );
  }

  if (
    supplied !== undefined &&
    destination !== undefined &&
    !arrowUtil.compareTypes(destination.type, supplied.type)
  ) {
    supplied = await castSuppliedVectors(
      supplied,
      destination.type,
      destination.column,
    );
  }
  const vectorType =
    destination?.type ??
    (isFixedSizeList(suppliedType) ? suppliedType : undefined);
  let inputs: T[];
  if (supplied !== undefined) {
    inputs = [];
    for (let i = 0; i < supplied.length; i++) {
      if (!supplied.isValid(i)) {
        inputs.push(source.get(i));
      }
    }
  } else {
    // Iterate over logical Arrow values. toArray() can expose raw storage
    // (e.g. Float16 bits) and lose nulls for numeric columns.
    inputs = Array.from(source);
  }

  const vectors = await embedding.computeSourceEmbeddings(inputs);
  if (vectors.length !== inputs.length) {
    throw new Error(
      "Embedding function did not return an embedding for each input element",
    );
  }
  if (supplied === undefined) {
    return { vectors, vectorType };
  }

  let next = 0;
  return {
    vectors: Array.from(supplied, (vector) =>
      vector == null ? vectors[next++] : Array.from(vector as Iterable<number>),
    ),
    vectorType,
  };
}

/** Helper function to apply embeddings from metadata to an input table */
async function applyEmbeddingsFromMetadata(
  table: ArrowTable,
  schema: Schema,
  useDestinationVectorType: boolean,
  embeddingCache?: TableEmbeddingFunctionCache,
): Promise<ArrowTable> {
  const registry = getRegistry();
  const functions = parseEmbeddingMetadata(
    schema.metadata.get("embedding_functions")!,
  );

  const columns: Record<string, Vector> = Object.create(null);
  for (const field of table.schema.fields) {
    columns[field.name] = table.getChild(field.name)!;
  }

  for (const entry of functions) {
    const { sourceColumn, vectorColumn } = entry;
    const existingColumn = columns[vectorColumn];
    if (table.numRows === 0 || existingColumn?.nullCount === 0) {
      continue;
    }

    const source = columns[sourceColumn];
    if (source === undefined) {
      throw new Error(
        `Cannot apply embedding function because the source column '${sourceColumn}' was not present in the data`,
      );
    }
    let embedding: EmbeddingFunction;
    if (embeddingCache !== undefined) {
      embedding = await embeddingCache.resolve(entry);
    } else {
      const resolved = await registry.parseFunctions(
        new Map([["embedding_functions", JSON.stringify([entry])]]),
      );
      embedding = resolved.get(vectorColumn)!.function;
    }
    const schemaType = schema.fields.find((f) => f.name === vectorColumn)!.type;
    const { vectors, vectorType } = await embedMissingRows(
      source,
      existingColumn,
      embedding,
      (useDestinationVectorType || isVariableListType(existingColumn?.type)) &&
        isFixedSizeList(schemaType)
        ? { type: schemaType, column: vectorColumn }
        : undefined,
    );
    const destType = vectorType ?? schemaType;
    if (!isFixedSizeList(destType)) {
      throw new Error(
        "Expected FixedSizeList as datatype for vector field, instead got: " +
          destType,
      );
    }
    columns[vectorColumn] = makeVector(
      vectors,
      destType,
      undefined,
      undefined,
      false,
      vectorColumn,
    );
  }

  // Add any missing columns from the schema as null vectors
  for (const field of schema.fields) {
    if (!(field.name in columns)) {
      const nullValues = new Array(table.numRows).fill(null);
      columns[field.name] = makeVector(
        nullValues,
        field.type,
        undefined,
        field.nullable,
      );
    }
  }

  const newTable = new ArrowTable(columns);
  return alignTable(newTable, schema);
}

/** Helper function to apply embeddings to an input table */
async function applyEmbeddings<T>(
  table: ArrowTable,
  embeddings?: EmbeddingFunctionConfig,
  schema?: SchemaLike,
  options?: {
    useDestinationVectorType?: boolean;
    embeddingCache?: TableEmbeddingFunctionCache;
  },
): Promise<ArrowTable> {
  if (schema !== undefined && schema !== null) {
    const target = sanitizeSchema(schema);
    schema = target;
    if (target.metadata.has("embedding_functions") || embeddings != null) {
      const schemaBuffer = (value: Schema): Buffer =>
        bufferView(
          RecordBatchFileWriter.writeAll(new ArrowTable(value)).toUint8Array(
            true,
          ),
        );
      validateArrowExtensionSchemas(
        schemaBuffer(table.schema),
        schemaBuffer(target),
      );
    }
  }
  const stored = schema?.metadata.get("embedding_functions");
  // `LanceSchema` stores an empty list when no column has an embedding function.
  // It must not hide the function that the caller passes.
  if (
    stored !== undefined &&
    (embeddings == null || parseEmbeddingMetadata(stored).length > 0)
  ) {
    return applyEmbeddingsFromMetadata(
      table,
      schema as Schema,
      options?.useDestinationVectorType ?? false,
      options?.embeddingCache,
    );
  } else if (embeddings == null || embeddings === undefined) {
    return table;
  }

  let schemaMetadata =
    schema?.metadata ?? table.schema.metadata ?? new Map<string, string>();

  if (!(embeddings == null || embeddings === undefined)) {
    const registry = getRegistry();
    const embeddingMetadata = registry.getTableMetadata([embeddings]);
    schemaMetadata = new Map([...schemaMetadata, ...embeddingMetadata]);
  }

  // Convert from ArrowTable to Record<String, Vector>
  const newColumns: Record<string, Vector> = Object.create(null);
  for (let idx = 0; idx < table.numCols; idx++) {
    const name = table.schema.fields[idx].name;
    // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
    newColumns[name] = table.getChildAt(idx)!;
  }

  const sourceColumn = newColumns[embeddings.sourceColumn];
  const destColumn = embeddings.vectorColumn ?? "vector";
  const innerDestType =
    embeddings.function.embeddingDataType() ?? new Float32();
  if (sourceColumn === undefined) {
    throw new Error(
      `Cannot apply embedding function because the source column '${embeddings.sourceColumn}' was not present in the data`,
    );
  }

  if (table.numRows === 0) {
    if (Object.prototype.hasOwnProperty.call(newColumns, destColumn)) {
      // We have an empty table and it already has the embedding column so no work needs to be done
      // Note: we don't return an error like we did below because this is a common occurrence.  For example,
      // if we call convertToTable with 0 records and a schema that includes the embedding
      let newTable = table;
      if (schema != null) {
        newTable = alignTable(newTable, schema as Schema);
      }
      return new ArrowTable(
        new Schema(newTable.schema.fields, schemaMetadata),
        newTable.batches,
      );
    }
    let destField: Field;
    const dimensions = embeddings.function.ndims();
    if (dimensions !== undefined) {
      destField = new Field(
        destColumn,
        newVectorType(dimensions, innerDestType),
        true,
      );
    } else if (schema != null) {
      const schemaField = schema.fields.find((f) => f.name === destColumn);
      if (schemaField != null) {
        destField = sanitizeField(schemaField);
      } else {
        throw new Error(
          `Attempt to apply embeddings to an empty table failed because schema was missing embedding column '${destColumn}'`,
        );
      }
    } else {
      throw new Error(
        "Attempt to apply embeddings to an empty table when the embeddings function does not specify `embeddingDimension`",
      );
    }
    const emptyTable = new ArrowTable(
      new Schema([...table.schema.fields, destField], schemaMetadata),
    );
    if (schema != null) {
      if (schema.fields.find((f) => f.name === destColumn) === undefined) {
        throw new Error(
          `When using embedding functions and specifying a schema the schema should include the embedding column but the column ${destColumn} was missing`,
        );
      }
      const aligned = alignTable(emptyTable, schema as Schema);
      return new ArrowTable(
        new Schema(aligned.schema.fields, schemaMetadata),
        aligned.batches,
      );
    }
    return emptyTable;
  } else {
    const existingColumn = newColumns[destColumn];
    if (existingColumn?.nullCount === 0) {
      let newTable = table;
      if (schema != null) {
        newTable = alignTable(newTable, schema as Schema);
      }
      return new ArrowTable(
        new Schema(newTable.schema.fields, schemaMetadata),
        newTable.batches,
      );
    }

    let destination: { type: FixedSizeList; column: string } | undefined;
    if (
      existingColumn !== undefined &&
      existingColumn.nullCount < existingColumn.length &&
      isVariableListType(existingColumn.type)
    ) {
      if (schema != null) {
        const schemaType = schema.fields.find(
          (f) => f.name === destColumn,
        )?.type;
        if (isFixedSizeList(schemaType)) {
          destination = { type: schemaType, column: destColumn };
        }
      } else {
        const dimensions =
          embeddings.function.ndims() ?? firstListLength(existingColumn);
        if (dimensions !== undefined) {
          destination = {
            type: newVectorType(dimensions, innerDestType),
            column: destColumn,
          };
        }
      }
    }
    const { vectors, vectorType } = await embedMissingRows<T>(
      sourceColumn,
      existingColumn,
      embeddings.function,
      destination,
    );
    // A function may return null for a row it has no embedding for.
    const dimensions =
      vectorType?.listSize ??
      (vectors as (ArrayLike<number> | null | undefined)[]).find(
        (vector) => vector != null,
      )?.length ??
      embeddings.function.ndims();
    if (dimensions === undefined) {
      throw new Error(
        "Cannot infer the vector dimension because the embedding function returned no embeddings and does not implement `ndims`",
      );
    }
    const destType = vectorType ?? newVectorType(dimensions, innerDestType);
    newColumns[destColumn] = makeVector(
      vectors,
      destType,
      undefined,
      undefined,
      false,
      destColumn,
    );
  }

  const preservedFields = table.schema.fields.map((field) => {
    if (field.name === destColumn) {
      const destVec = newColumns[destColumn];
      return destVec.type === field.type
        ? field
        : new Field(field.name, destVec.type, field.nullable, field.metadata);
    }
    return field;
  });
  if (!table.schema.fields.some((field) => field.name === destColumn)) {
    preservedFields.push(
      new Field(destColumn, newColumns[destColumn].type, true),
    );
  }
  let newTable = tableFromNamedColumns(
    new Schema(preservedFields, schemaMetadata),
    newColumns,
  );
  if (schema != null) {
    if (schema.fields.find((f) => f.name === destColumn) === undefined) {
      throw new Error(
        `When using embedding functions and specifying a schema the schema should include the embedding column but the column ${destColumn} was missing`,
      );
    }
    newTable = alignTable(newTable, schema as Schema);
    newTable = new ArrowTable(
      new Schema(newTable.schema.fields, schemaMetadata),
      newTable.batches,
    );
  }

  return newTable;
}

/**
 * Convert an Array of records into an Arrow Table, optionally applying an
 * embeddings function to it.
 *
 * This function calls `makeArrowTable` first to create the Arrow Table.
 * Any provided `makeTableOptions` (e.g. a schema) will be passed on to
 * that call.
 *
 * Existing vectors are kept. The embedding function only receives source
 * values for rows that are missing a vector.
 *
 * The embedding function will be passed a column of values (based on the
 * `sourceColumn` of the embedding function) and expects to receive back
 * number[][] which will be converted into a fixed size list column.  By
 * default this will be a fixed size list of Float32 but that can be
 * customized by the `embeddingDataType` property of the embedding function.
 *
 * If a schema is provided in `makeTableOptions` then it should include the
 * embedding columns.  If no schema is provided then embedding columns will
 * be placed at the end of the table, after all of the input columns.
 */
export async function convertToTable(
  data: Array<Record<string, unknown>>,
  embeddings?: EmbeddingFunctionConfig,
  makeTableOptions?: Partial<MakeArrowTableOptions>,
  internalOptions?: {
    schemaTrusted?: boolean;
    embeddingCache?: TableEmbeddingFunctionCache;
  },
): Promise<ArrowTable> {
  let processedData = data;

  // If we have a schema with embedding metadata, we need to preprocess the data
  // to ensure all nested fields are present
  if (
    makeTableOptions?.schema &&
    makeTableOptions.schema.metadata?.has("embedding_functions")
  ) {
    processedData = ensureNestedFieldsExist(
      data,
      makeTableOptions.schema as Schema,
    );
  }

  processedData = await resolveBlobInputs(
    processedData,
    makeTableOptions?.schema,
  );

  const table = makeArrowTableInternal(
    processedData,
    makeTableOptions,
    undefined,
    internalOptions,
  );
  return await applyEmbeddings(table, embeddings, makeTableOptions?.schema, {
    embeddingCache: internalOptions?.embeddingCache,
  });
}

/** Creates the Arrow Type for a Vector column with dimension `dim` */
export function newVectorType<T extends Float>(
  dim: number,
  innerType: unknown,
): FixedSizeList<T> {
  // in Lance we always default to have the elements nullable, so we need to set it to true
  // otherwise we often get schema mismatches because the stored data always has schema with nullable elements
  const children = new Field("item", <T>sanitizeType(innerType), true);
  return new FixedSizeList(dim, children);
}

/** Wrap an IPC writer's freshly assembled output as a Buffer without copying it. */
function bufferView(bytes: Uint8Array): Buffer {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/**
 * Collect the output of an Arrow IPC writer.
 *
 * Arrow's `toUint8Array()` merges neighboring chunks when their ranges in one
 * `ArrayBuffer` overlap. Two columns that share values would then be written
 * once, and every later byte would be read from the wrong place.
 *
 * @internal
 */
export async function ipcBuffer(writer: RecordBatchWriter): Promise<Buffer> {
  const chunks: Uint8Array[] = [];
  for await (const chunk of writer) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

/**
 * Serialize an Array of records into a buffer using the Arrow IPC File serialization
 *
 * This function will call `convertToTable` and pass on `embeddings` and `schema`
 *
 * `schema` is required if data is empty
 */
export async function fromRecordsToBuffer(
  data: Array<Record<string, unknown>>,
  embeddings?: EmbeddingFunctionConfig,
  schema?: Schema,
): Promise<Buffer> {
  if (schema !== undefined && schema !== null) {
    schema = sanitizeSchema(schema);
  }
  const table = prepareTableForIpc(
    await convertToTable(data, embeddings, { schema }),
  );
  const writer = RecordBatchFileWriter.writeAll(table);
  return ipcBuffer(writer);
}

/**
 * Serialize an Array of records into a buffer using the Arrow IPC Stream serialization
 *
 * This function will call `convertToTable` and pass on `embeddings` and `schema`
 *
 * `schema` is required if data is empty
 */
export async function fromRecordsToStreamBuffer(
  data: Array<Record<string, unknown>>,
  embeddings?: EmbeddingFunctionConfig,
  schema?: Schema,
): Promise<Buffer> {
  if (schema !== undefined && schema !== null) {
    schema = sanitizeSchema(schema);
  }
  const table = prepareTableForIpc(
    await convertToTable(data, embeddings, { schema }),
  );
  const writer = RecordBatchStreamWriter.writeAll(table);
  return ipcBuffer(writer);
}

// `Type.Utf8View` as a number, like BINARY_VIEW_TYPE_ID: the enum members only
// exist in Arrow 21+, and this module compiles against every supported release.
const UTF8_VIEW_TYPE_ID = 24;
const BINARY_VIEW_ELEMENT_WIDTH = 16;
const BINARY_VIEW_INLINE_CAPACITY = 12;

interface MaterializeViewContext {
  types: Map<DataType, DataType>;
  dictionaries: Map<Vector, Vector>;
  dictChunks: Map<ArrowData, ArrowData>;
}

function createMaterializeViewContext(): MaterializeViewContext {
  return {
    types: new Map(),
    dictionaries: new Map(),
    dictChunks: new Map(),
  };
}

function materializeViewType(
  type: DataType,
  ctx?: MaterializeViewContext,
): DataType {
  const cached = ctx?.types.get(type);
  if (cached !== undefined) {
    return cached;
  }
  const typeId = type.typeId as number;
  let result: DataType = type;
  if (typeId === UTF8_VIEW_TYPE_ID) {
    result = new Utf8();
  } else if (typeId === BINARY_VIEW_TYPE_ID) {
    result = new Binary();
  } else if (DataType.isStruct(type)) {
    const children = type.children.map((child) =>
      materializeViewField(child, ctx),
    );
    if (!children.every((child, i) => child === type.children[i])) {
      result = new Struct(children);
    }
  } else if (isList(type)) {
    const child = materializeViewField(type.children[0], ctx);
    if (child !== type.children[0]) {
      result = new List(child);
    }
  } else if (isLargeList(type)) {
    const child = materializeViewField(type.children[0], ctx);
    if (child !== type.children[0]) {
      result = new (type.constructor as new (child: Field) => DataType)(child);
    }
  } else if (isFixedSizeList(type)) {
    const child = materializeViewField(type.children[0], ctx);
    if (child !== type.children[0]) {
      result = new FixedSizeList(type.listSize, child);
    }
  } else if (DataType.isMap(type)) {
    const entries = materializeViewField(type.children[0], ctx);
    if (entries !== type.children[0]) {
      result = new Map_(entries as Field<Struct>, type.keysSorted);
    }
  } else if (DataType.isDictionary(type)) {
    const dictionary = materializeViewType(type.dictionary, ctx);
    if (dictionary !== type.dictionary) {
      result = new Dictionary(
        dictionary,
        type.indices,
        type.id,
        type.isOrdered,
      );
    }
  } else if (DataType.isUnion(type)) {
    const children = type.children.map((child) =>
      materializeViewField(child, ctx),
    );
    if (!children.every((child, i) => child === type.children[i])) {
      result = new Union(type.mode, type.typeIds, children);
    }
  }
  ctx?.types.set(type, result);
  return result;
}

function materializeViewField(
  field: Field,
  ctx?: MaterializeViewContext,
): Field {
  const type = materializeViewType(field.type, ctx);
  return type === field.type
    ? field
    : new Field(field.name, type, field.nullable, field.metadata);
}

/**
 * Copy a Utf8View / BinaryView `Data` directly from its raw view buffers into
 * `Utf8` / `Binary` without decoding through JS strings (which strips leading
 * UTF-8 BOM U+FEFF bytes via Arrow JS's TextDecoder).
 */
function materializeLeafViewData(
  child: ArrowData,
  type: Utf8 | Binary,
): ArrowData {
  const length = child.length;
  const viewData = child as unknown as {
    values?: Uint8Array;
    variadicBuffers?: ReadonlyArray<Uint8Array>;
  };
  const values = viewData.values;
  const variadicBuffers = viewData.variadicBuffers ?? [];
  const offsets = new Int32Array(length + 1);
  const slices: (Uint8Array | null)[] = new Array(length);
  const hasNulls = child.nullCount > 0;
  const validity: boolean[] | undefined = hasNulls
    ? new Array<boolean>(length)
    : undefined;
  let nullCount = 0;
  let totalBytes = 0;

  for (let i = 0; i < length; i++) {
    if (hasNulls && !child.getValid(i)) {
      validity![i] = false;
      nullCount++;
      slices[i] = null;
      offsets[i + 1] = totalBytes;
      continue;
    }
    if (validity !== undefined) {
      validity[i] = true;
    }
    if (!values) {
      throw new Error("BinaryView data is missing view buffer");
    }
    const viewOffset = i * BINARY_VIEW_ELEMENT_WIDTH;
    const end = viewOffset + BINARY_VIEW_ELEMENT_WIDTH;
    if (end > values.length) {
      throw new Error(
        `BinaryView data buffer is too short: expected ${BINARY_VIEW_ELEMENT_WIDTH} bytes, got ${Math.max(0, values.length - viewOffset)}`,
      );
    }
    const view = new DataView(
      values.buffer,
      values.byteOffset + viewOffset,
      BINARY_VIEW_ELEMENT_WIDTH,
    );
    const size = view.getInt32(0, true);
    if (size < 0) {
      throw new Error(`BinaryView size must be non-negative, got ${size}`);
    }
    let bytes: Uint8Array;
    if (size === 0) {
      bytes = new Uint8Array(0);
    } else if (size <= BINARY_VIEW_INLINE_CAPACITY) {
      bytes = values.subarray(viewOffset + 4, viewOffset + 4 + size);
    } else {
      const bufferIndex = view.getInt32(8, true);
      const bufOffset = view.getInt32(12, true);
      if (bufferIndex < 0 || bufferIndex >= variadicBuffers.length) {
        throw new Error(
          `BinaryView variadic buffer index ${bufferIndex} is out of bounds`,
        );
      }
      const variadic = variadicBuffers[bufferIndex];
      if (!variadic) {
        throw new Error(`BinaryView variadic buffer ${bufferIndex} is missing`);
      }
      if (bufOffset < 0 || bufOffset + size > variadic.length) {
        throw new Error(
          `BinaryView slice [${bufOffset}, ${bufOffset + size}) is out of bounds for buffer ${bufferIndex} of length ${variadic.length}`,
        );
      }
      bytes = variadic.subarray(bufOffset, bufOffset + size);
    }
    slices[i] = bytes;
    totalBytes += bytes.byteLength;
    if (totalBytes > 0x7fffffff) {
      throw new Error(
        `BinaryView materialized byte length ${totalBytes} exceeds Int32 offset capacity`,
      );
    }
    offsets[i + 1] = totalBytes;
  }

  const outBytes = new Uint8Array(totalBytes);
  let cursor = 0;
  for (let i = 0; i < length; i++) {
    const slice = slices[i];
    if (slice && slice.byteLength > 0) {
      outBytes.set(slice, cursor);
      cursor += slice.byteLength;
    }
  }

  const nullBitmap =
    nullCount > 0 && validity !== undefined
      ? arrowUtil.packBools(validity)
      : undefined;
  return type instanceof Utf8
    ? makeData({
        type,
        length,
        nullCount,
        nullBitmap,
        valueOffsets: offsets,
        data: outBytes,
      })
    : makeData({
        type,
        length,
        nullCount,
        nullBitmap,
        valueOffsets: offsets,
        data: outBytes,
      });
}

/**
 * Recursively convert any Utf8View / BinaryView `Data` (including inside
 * nested containers and dictionaries) into offset-based `Utf8` / `Binary`.
 */
function materializeViewData(
  child: ArrowData,
  type: DataType,
  ctx: MaterializeViewContext,
): ArrowData {
  const childTypeId = child.type.typeId as number;
  if (
    childTypeId === UTF8_VIEW_TYPE_ID ||
    childTypeId === BINARY_VIEW_TYPE_ID
  ) {
    return materializeLeafViewData(child, type as Utf8 | Binary);
  }
  if (materializeViewType(child.type, ctx) === child.type) {
    return child;
  }
  if (DataType.isDictionary(type) && child.dictionary != null) {
    let dictionary = ctx.dictionaries.get(child.dictionary);
    if (dictionary === undefined) {
      dictionary = new Vector(
        child.dictionary.data.map((chunk) => {
          let converted = ctx.dictChunks.get(chunk);
          if (converted === undefined) {
            converted = materializeViewData(chunk, type.dictionary, ctx);
            ctx.dictChunks.set(chunk, converted);
          }
          return converted;
        }),
      );
      ctx.dictionaries.set(child.dictionary, dictionary);
    }
    return new ArrowData(
      type,
      child.offset,
      child.length,
      child.nullCount,
      child as unknown as ArrowData<DataType>,
      child.children,
      dictionary,
    );
  }
  const targetChildren = (type as { children?: Field[] }).children;
  if (targetChildren && child.children.length > 0) {
    const children = child.children.map((nested, i) =>
      materializeViewData(nested, targetChildren[i].type, ctx),
    );
    return new ArrowData(
      type,
      child.offset,
      child.length,
      child.nullCount,
      child as unknown as ArrowData<DataType>,
      children,
      child.dictionary,
    );
  }
  return child;
}

/**
 * Rebuild any Utf8View / BinaryView column (top-level, nested, or dictionary)
 * as Utf8 / Binary.
 *
 * Lance stores the view types as their offset-based equivalents anyway, so
 * nothing is lost. Doing it here also sidesteps an Arrow JS 21 bug: its IPC
 * writer emits a truncated views buffer for a *sliced* view array, which the
 * Rust reader rejects with "Need at least N bytes in buffers[0]".
 *
 * The record batches are rebuilt positionally rather than through a
 * `Record<string, Vector>`: JavaScript enumerates integer-like keys first, so
 * a field named e.g. `"1"` would otherwise be paired with the wrong column.
 *
 * Tables without view columns are returned as-is.
 */
/** @internal */
export function materializeViewColumns(table: ArrowTable): ArrowTable {
  const ctx = createMaterializeViewContext();
  const fields = table.schema.fields.map((field) =>
    materializeViewField(field, ctx),
  );
  if (fields.every((field, i) => field === table.schema.fields[i])) {
    return table;
  }
  const schema = new Schema(fields, table.schema.metadata);
  const batches = table.batches.map((batch) => {
    const children = batch.data.children.map((child, i) =>
      fields[i] === table.schema.fields[i]
        ? child
        : materializeViewData(child, fields[i].type, ctx),
    );
    const data = makeData({
      type: new Struct(fields),
      length: batch.numRows,
      nullCount: 0,
      children,
    });
    return new RecordBatch(schema, data);
  });
  return new ArrowTable(schema, batches);
}

/**
 * Every dictionary-encoded `Data` under `data`, by dictionary id.  The id is
 * read from `type`, the schema's type, as the Arrow IPC writers do: a batch's
 * `Data` can carry another id, for example after `Table.concat`.
 */
function collectDictionaryData(
  type: DataType,
  data: ArrowData,
  found: Map<number, ArrowData<Dictionary>[]>,
  orderedIds: Set<number>,
): void {
  if (DataType.isDictionary(type)) {
    const nodes = found.get(type.id) ?? [];
    const node = data as ArrowData<Dictionary>;
    nodes.push(node);
    found.set(type.id, nodes);
    if (type.isOrdered || node.type.isOrdered) {
      orderedIds.add(type.id);
    }
  }
  (type.children ?? []).forEach((field: Field, i: number) => {
    const child = data.children?.[i];
    if (child !== undefined) {
      collectDictionaryData(field.type, child, found, orderedIds);
    }
  });
}

/**
 * Whether the Arrow IPC writers can write these dictionaries, in batch order,
 * as one dictionary: each one is the previous one, or the previous one's
 * chunks followed by more (written as a delta).
 */
function dictionariesShared(nodes: ArrowData<Dictionary>[]): boolean {
  let previous: Vector | undefined;
  for (const { dictionary } of nodes) {
    if (dictionary === undefined || dictionary === previous) {
      continue;
    }
    if (
      previous !== undefined &&
      (previous.data.length === 0 ||
        dictionary.data.length < previous.data.length ||
        previous.data.some((chunk, i) => dictionary.data[i] !== chunk))
    ) {
      return false;
    }
    previous = dictionary;
  }
  return true;
}

/**
 * The bytes of one entry of `data`, when its values are fixed-width and
 * stored as they are, such as integers, floats, timestamps and decimals.
 * `.get()` is not exact for all of these: sub-millisecond timestamps, for
 * example, come back as float milliseconds.
 */
function fixedWidth(
  data: ArrowData,
): { values: Uint8Array; width: number; bytes: number } | undefined {
  const { type } = data;
  if (
    !utilTypes.isTypedArray(data.values) ||
    data.valueOffsets !== undefined ||
    data.children.length > 0 ||
    !(
      DataType.isInt(type) ||
      DataType.isFloat(type) ||
      DataType.isDate(type) ||
      DataType.isTime(type) ||
      DataType.isTimestamp(type) ||
      DataType.isDuration(type) ||
      DataType.isInterval(type) ||
      DataType.isDecimal(type) ||
      DataType.isFixedSizeBinary(type)
    )
  ) {
    return undefined;
  }
  // Typed so that `set` and `subarray` type-check; any typed array works.
  const values = data.values as Uint8Array;
  return {
    values,
    width: data.stride,
    bytes: data.stride * values.BYTES_PER_ELEMENT,
  };
}

/**
 * Whether `type` stores variable-width byte slices using `valueOffsets` and a
 * byte `values` buffer (`Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`).
 */
function isVariableWidthBytes(type: DataType): boolean {
  return (
    isUtf8(type) || isLargeUtf8(type) || isBinary(type) || isLargeBinary(type)
  );
}

/**
 * A key for each entry of dictionary chunk `data`, equal for equal values.
 * Fixed-width, UTF-8 and binary values are compared by their raw stored bytes
 * (so leading UTF-8 BOMs are not stripped by `TextDecoder`); booleans by value.
 * Entries of any other type (lists, structs, maps and view types) receive
 * unique `{}` keys so equal values are not deduplicated.
 */
function dictionaryKeys(data: ArrowData): unknown[] {
  const fixed = fixedWidth(data);
  if (fixed !== undefined) {
    const { values, bytes } = fixed;
    const buffer = Buffer.from(
      values.buffer,
      values.byteOffset,
      values.byteLength,
    );
    return Array.from({ length: data.length }, (_, i) =>
      data.getValid(i)
        ? buffer.toString("latin1", i * bytes, (i + 1) * bytes)
        : null,
    );
  }
  const { type } = data;
  if (isVariableWidthBytes(type)) {
    if (data.length === 0) {
      return [];
    }
    const values = data.values as Uint8Array;
    const offsets = data.valueOffsets as Int32Array | BigInt64Array;
    const buffer = Buffer.from(
      values.buffer,
      values.byteOffset,
      values.byteLength,
    );
    return Array.from({ length: data.length }, (_, i) => {
      if (!data.getValid(i)) {
        return null;
      }
      const start = Number(offsets[i]);
      const end = Number(offsets[i + 1]);
      return buffer.toString("latin1", start, end);
    });
  }
  if (isBool(type)) {
    return Array.from(new Vector([data]));
  }
  return Array.from({ length: data.length }, () => ({}));
}

/**
 * A dictionary of the entries at `sources`, copied by raw bytes for
 * fixed-width, UTF-8 and binary types, and by value otherwise.
 */
function copyDictionaryEntries(
  type: DataType,
  sources: [ArrowData, number][],
): Vector {
  const DataCtor = ArrowData as unknown as new (
    ...args: unknown[]
  ) => ArrowData;
  if (isVariableWidthBytes(type)) {
    const large = isLargeUtf8(type) || isLargeBinary(type);
    let totalBytes = 0;
    for (const [data, i] of sources) {
      if (data.getValid(i)) {
        const offsets = data.valueOffsets as Int32Array | BigInt64Array;
        totalBytes += Number(offsets[i + 1]) - Number(offsets[i]);
      }
    }
    if (!large && totalBytes > 0x7fff_ffff) {
      throw new RangeError(
        `Merged ${type} dictionary requires ${totalBytes} bytes, exceeding the 32-bit offset limit (2,147,483,647 bytes). Use LargeUtf8 or LargeBinary.`,
      );
    }
    const valueOffsets = large
      ? new BigInt64Array(sources.length + 1)
      : new Int32Array(sources.length + 1);
    const values = new Uint8Array(totalBytes);
    const validity = new Uint8Array(Math.ceil(sources.length / 8));
    let cursor = 0;
    let nullCount = 0;
    sources.forEach(([data, i], j) => {
      if (valueOffsets instanceof BigInt64Array) {
        valueOffsets[j] = BigInt(cursor);
      } else {
        valueOffsets[j] = cursor;
      }
      if (data.getValid(i)) {
        const offsets = data.valueOffsets as Int32Array | BigInt64Array;
        const start = Number(offsets[i]);
        const end = Number(offsets[i + 1]);
        values.set((data.values as Uint8Array).subarray(start, end), cursor);
        cursor += end - start;
        validity[j >> 3] |= 1 << (j & 7);
      } else {
        nullCount++;
      }
    });
    if (valueOffsets instanceof BigInt64Array) {
      valueOffsets[sources.length] = BigInt(cursor);
    } else {
      valueOffsets[sources.length] = cursor;
    }
    return new Vector([
      new DataCtor(type, 0, sources.length, nullCount, {
        [BufferType.OFFSET]: valueOffsets,
        [BufferType.DATA]: values,
        [BufferType.VALIDITY]: validity,
      }),
    ]);
  }
  const fixed = fixedWidth(sources[0][0]);
  if (fixed === undefined) {
    const builder = makeBuilder({ type, nullValues: [null] });
    for (const [data, i] of sources) {
      builder.append(new Vector([data]).get(i));
    }
    return builder.finish().toVector();
  }
  const { width } = fixed;
  const Values = fixed.values.constructor as new (length: number) => Uint8Array;
  const values = new Values(sources.length * width);
  const validity = new Uint8Array(Math.ceil(sources.length / 8));
  let nullCount = 0;
  sources.forEach(([data, i], j) => {
    if (data.getValid(i)) {
      const from = data.values as Uint8Array;
      values.set(from.subarray(i * width, (i + 1) * width), j * width);
      validity[j >> 3] |= 1 << (j & 7);
    } else {
      nullCount++;
    }
  });
  return new Vector([
    new DataCtor(type, 0, sources.length, nullCount, {
      [BufferType.DATA]: values,
      [BufferType.VALIDITY]: validity,
    }),
  ]);
}

/**
 * Normalize a sliced `LargeUtf8` or `LargeBinary` chunk so `valueOffsets[0]`
 * is `0n` and `offset` is `0`.  Arrow JS 15 through 20 throw a `TypeError` in
 * `rebaseValueOffsets` when assembling a 64-bit offset buffer whose first
 * offset is non-zero.
 */
function normalizeLargeVariableChunk(chunk: ArrowData): ArrowData {
  if (isLargeUtf8(chunk.type) || isLargeBinary(chunk.type)) {
    const offsets = chunk.valueOffsets as BigInt64Array | undefined;
    if (
      (offsets !== undefined && offsets[0] !== 0n) ||
      (chunk.length > 0 && chunk.offset !== 0)
    ) {
      return copyDictionaryEntries(
        chunk.type,
        Array.from({ length: chunk.length }, (_, i) => [chunk, i]),
      ).data[0];
    }
  }
  return chunk;
}

type MergedDictionary = {
  dictionary: Vector;
  remaps: Map<Vector, Int32Array>;
};

/**
 * One dictionary for all `nodes` (one dictionary id), and for each of their
 * dictionaries the new index of every old one.  Equal values share one entry.
 *
 * If it fits the narrowest index type of the nodes, every dictionary that
 * adds a value is kept whole, as a chunk of the new dictionary, so no value is
 * copied (except sliced `LargeUtf8`/`LargeBinary` chunks, which are normalized
 * so `valueOffsets[0]` is `0n`).  Otherwise the new dictionary holds each
 * distinct value once.  Only when even that does not fit does this throw.
 *
 * Returns undefined to leave the nodes as they are: when no node has a
 * dictionary, and for an ordered dictionary that would need values from more
 * than one batch, whose order a merge cannot keep.
 */
function mergeDictionaries(
  nodes: ArrowData<Dictionary>[],
  ordered: boolean,
): MergedDictionary | undefined {
  const type = nodes[0].type;
  const dictionaries = [
    ...new Set(nodes.flatMap(({ dictionary }) => dictionary ?? [])),
  ];
  if (dictionaries.length === 0) {
    return undefined;
  }
  // Each distinct value, in order of first appearance: where it is in its
  // dictionary and in that dictionary's chunk.
  const sources: {
    dictionary: Vector;
    index: number;
    chunk: ArrowData;
    i: number;
  }[] = [];
  const kept = new Set<Vector>();
  const ordinals = new Map<Vector, Int32Array>();
  const ordinalOf = new Map<unknown, number>();
  for (const dictionary of dictionaries) {
    const ordinal = new Int32Array(dictionary.length);
    let index = 0;
    for (const chunk of dictionary.data) {
      dictionaryKeys(chunk).forEach((key, i) => {
        let found = ordinalOf.get(key);
        if (found === undefined) {
          found = sources.length;
          ordinalOf.set(key, found);
          sources.push({ dictionary, index: index + i, chunk, i });
          kept.add(dictionary);
        }
        ordinal[index + i] = found;
      });
      index += chunk.length;
    }
    ordinals.set(dictionary, ordinal);
  }
  if (kept.size > 1 && (ordered || nodes.some((node) => node.type.isOrdered))) {
    return undefined;
  }
  // Columns can share a dictionary id but not an index type.
  let indices = type.indices;
  let maxIndex = Number.POSITIVE_INFINITY;
  for (const node of nodes) {
    const { bitWidth, isSigned } = node.type.indices;
    const max = isSigned ? 2 ** (bitWidth - 1) - 1 : 2 ** bitWidth - 1;
    if (max < maxIndex) {
      maxIndex = max;
      indices = node.type.indices;
    }
  }
  const starts = new Map<Vector, number>();
  let length = 0;
  for (const dictionary of kept) {
    starts.set(dictionary, length);
    length += dictionary.length;
  }
  if (length - 1 <= maxIndex) {
    const positions = sources.map(
      ({ dictionary, index }) => starts.get(dictionary)! + index,
    );
    const remaps = new Map<Vector, Int32Array>();
    for (const [dictionary, ordinal] of ordinals) {
      remaps.set(
        dictionary,
        ordinal.map((o) => positions[o]),
      );
    }
    const rawChunks =
      kept.size === 0
        ? dictionaries[0].data
        : [...kept].flatMap(({ data }) => data);
    const chunks = rawChunks.map(normalizeLargeVariableChunk);
    const dictionary =
      kept.size === 0 && chunks.every((chunk, i) => chunk === rawChunks[i])
        ? dictionaries[0]
        : new Vector(chunks);
    return { dictionary, remaps };
  }
  if (sources.length - 1 > maxIndex) {
    throw new Error(
      `The record batches of a ${type} column hold ${sources.length} ` +
        `distinct dictionary values together, more than ${indices} ` +
        "indices can address. Use a wider index type.",
    );
  }
  return {
    dictionary: copyDictionaryEntries(
      type.dictionary,
      sources.map(({ chunk, i }) => [chunk, i]),
    ),
    remaps: ordinals,
  };
}

/** `data` with its dictionary-encoded descendants pointing at `merged`. */
function withMergedDictionaries(
  type: DataType,
  data: ArrowData,
  merged: Map<number, MergedDictionary>,
): ArrowData {
  const DataCtor = ArrowData as unknown as new (
    ...args: unknown[]
  ) => ArrowData;
  if (DataType.isDictionary(type)) {
    const target = merged.get(type.id);
    const remap =
      data.dictionary === undefined
        ? undefined
        : target?.remaps.get(data.dictionary);
    if (target === undefined || remap === undefined) {
      return data;
    }
    const old = data.values as ArrayLike<number | bigint>;
    const { indices } = (data as ArrowData<Dictionary>).type;
    const values = new indices.ArrayType(data.length) as unknown as (
      | number
      | bigint
    )[];
    const big = (indices.bitWidth as number) === 64;
    for (let i = 0; i < data.length; i++) {
      if (!data.getValid(i)) {
        // A null slot can hold any index, even one past the dictionary.
        values[i] = big ? 0n : 0;
        continue;
      }
      const raw = old[i];
      const mapped =
        typeof raw === "bigint"
          ? raw >= 0n && raw < BigInt(remap.length)
            ? remap[Number(raw)]
            : undefined
          : typeof raw === "number" &&
              Number.isInteger(raw) &&
              raw >= 0 &&
              raw < remap.length
            ? remap[raw]
            : undefined;
      if (mapped === undefined) {
        throw new RangeError(
          `Invalid dictionary index ${String(raw)} at row ${i} for a ${type} dictionary of length ${remap.length}.`,
        );
      }
      values[i] = big ? BigInt(mapped) : mapped;
    }
    return new DataCtor(
      data.type,
      data.offset,
      data.length,
      data.nullCount,
      { [BufferType.DATA]: values, [BufferType.VALIDITY]: data.nullBitmap },
      [],
      target.dictionary,
    );
  }
  const fields: Field[] = type.children ?? [];
  if (fields.length === 0 || data.children === undefined) {
    return data;
  }
  const children = data.children.map((child, i) =>
    fields[i] === undefined
      ? child
      : withMergedDictionaries(fields[i].type, child, merged),
  );
  if (children.every((child, i) => child === data.children[i])) {
    return data;
  }
  return new DataCtor(
    data.type,
    data.offset,
    data.length,
    data.nullCount,
    data,
    children,
    data.dictionary,
    (data as { variadicBuffers?: unknown }).variadicBuffers,
  );
}

/**
 * Give each dictionary-encoded column one dictionary for all record batches.
 *
 * The Arrow IPC file format cannot replace a dictionary from one batch to the
 * next.  Arrow JS 17 and later throw "The Arrow File format does not support
 * replacement dictionaries".  Arrow JS 15 and 16 write the later dictionary
 * as an extension of the first, so the indices of later batches point at the
 * wrong values.  Every batch of `query().toArrow()` has its own dictionary, as
 * does a table joined with `concat`.
 *
 * Batches whose dictionaries already share their chunks are kept.  Otherwise
 * the dictionaries are merged and the indices rewritten.  A table without
 * such columns is returned as-is.
 */
/** @internal */
export function shareDictionaries(table: ArrowTable): ArrowTable {
  if (table.batches.length < 2 || table.schema.dictionaries.size === 0) {
    return table;
  }
  const found = new Map<number, ArrowData<Dictionary>[]>();
  const orderedIds = new Set<number>();
  for (const batch of table.batches) {
    collectDictionaryData(
      new Struct(batch.schema.fields),
      batch.data,
      found,
      orderedIds,
    );
  }
  const merged = new Map<number, MergedDictionary>();
  for (const [id, nodes] of found) {
    const result = dictionariesShared(nodes)
      ? undefined
      : mergeDictionaries(nodes, orderedIds.has(id));
    if (result !== undefined) {
      merged.set(id, result);
    }
  }
  if (merged.size === 0) {
    return table;
  }
  // apache-arrow 21 added record batch metadata; older releases take no
  // third argument.
  const Batch = RecordBatch as unknown as new (
    ...args: unknown[]
  ) => RecordBatch;
  const batches = table.batches.map((batch) => {
    const data = withMergedDictionaries(
      new Struct(batch.schema.fields),
      batch.data,
      merged,
    );
    const { metadata } = batch as { metadata?: unknown };
    return metadata === undefined
      ? new Batch(batch.schema, data)
      : new Batch(batch.schema, data, metadata);
  });
  return new ArrowTable(table.schema, batches);
}

/**
 * Serialize an Arrow Table into a buffer using the Arrow IPC File serialization
 *
 * This function will apply `embeddings` to the table in a manner similar to
 * `convertToTable`.
 *
 * `schema` is required if the table is empty
 */
export async function fromTableToBuffer(
  table: ArrowTable,
  embeddings?: EmbeddingFunctionConfig,
  schema?: SchemaLike,
): Promise<Buffer> {
  if (schema !== undefined && schema !== null) {
    schema = sanitizeSchema(schema);
  }
  const sanitized = sanitizeTable(table);
  return serializeTableToBuffer(
    await applyEmbeddings(sanitized, embeddings, schema),
  );
}

let allNullBoolIpcNeedsWorkaround: boolean | undefined;

/**
 * Arrow JS 15-20 emits a zero-byte values buffer for any all-null Boolean
 * array (apache/arrow-js#68), which Rust's arrow-ipc reader rejects.
 * Fixed in Arrow JS 21.
 */
function needsAllNullBoolIpcWorkaround(): boolean {
  if (allNullBoolIpcNeedsWorkaround === undefined) {
    const sample = makeData({
      type: new Bool(),
      length: 1,
      nullCount: 1,
      nullBitmap: new Uint8Array(1),
      data: new Uint8Array(1),
    });
    const bytes = RecordBatchFileWriter.writeAll(
      new ArrowTable({ b: arrowMakeVector(sample) }),
    ).toUint8Array(true);
    const decoded = tableFromIPC(bytes);
    allNullBoolIpcNeedsWorkaround =
      (decoded.getChild("b")?.data[0]?.values?.byteLength ?? 0) === 0;
  }
  return allNullBoolIpcNeedsWorkaround;
}

function wrapBoolDataForIpc<T extends DataType>(
  data: ArrowData<T>,
): ArrowData<T> {
  const applyIfAllNull = (node: ArrowData<T>): ArrowData<T> => {
    const trueNullCount = node.nullCount;
    let patched: ArrowData<T>;
    if (node.length > 0 && trueNullCount >= node.length) {
      const byteLen = Math.ceil((node.offset + node.length) / 8);
      const rawValues: unknown = node.values;
      const values =
        rawValues instanceof Uint8Array && rawValues.byteLength >= byteLen
          ? rawValues
          : new Uint8Array(byteLen);
      const rawNullBitmap: unknown = node.nullBitmap;
      const nullBitmap =
        rawNullBitmap instanceof Uint8Array &&
        rawNullBitmap.byteLength >= byteLen
          ? rawNullBitmap
          : new Uint8Array(byteLen);
      patched = makeData({
        type: node.type as unknown as Bool,
        offset: node.offset,
        length: node.length,
        nullCount: trueNullCount,
        nullBitmap,
        data: values,
      }) as unknown as ArrowData<T>;
      // In Arrow JS 15-20, VectorAssembler.visit reads `nullCount` once to
      // write the FieldNode and validity bitmap, then assembleBoolVector reads
      // it a second time and drops the values buffer when `nullCount >= length`.
      let reads = 0;
      Object.defineProperty(patched, "nullCount", {
        configurable: true,
        get() {
          reads += 1;
          return reads === 1 ? node.length : 0;
        },
      });
    } else {
      patched = node.clone();
    }
    // Preserve the workaround across writer-created slices (e.g. Arrow's
    // List/Map assemblers calling `child.slice(begin, end - begin)`).
    patched.slice = (offset: number, length: number) =>
      applyIfAllNull(
        ArrowData.prototype.slice.call(patched, offset, length) as ArrowData<T>,
      );
    return patched;
  };
  return applyIfAllNull(data);
}

function patchAllNullBoolDataForIpc<T extends DataType>(
  data: ArrowData<T>,
): ArrowData<T> {
  if (!data || !Array.isArray(data.children)) {
    return data;
  }
  let changed = false;
  let children = data.children;
  if (children.length > 0) {
    const nextChildren = children.map((child) => {
      const next = patchAllNullBoolDataForIpc(child);
      if (next !== child) {
        changed = true;
      }
      return next;
    });
    if (changed) {
      children = nextChildren;
    }
  }
  if (DataType.isBool(data.type) && data.length > 0 && data.nullCount > 0) {
    return wrapBoolDataForIpc(data);
  }
  if (!changed) {
    return data;
  }
  return data.clone(
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    children,
  ) as ArrowData<T>;
}

/** @internal */
export function prepareTableForIpc(table: ArrowTable): ArrowTable {
  if (table.batches.length === 0 || !needsAllNullBoolIpcWorkaround()) {
    return table;
  }
  let changed = false;
  const batches = table.batches.map((batch) => {
    if (batch.numRows === 0) {
      return batch;
    }
    const nextData = patchAllNullBoolDataForIpc(batch.data);
    if (nextData === batch.data) {
      return batch;
    }
    changed = true;
    return new RecordBatch(batch.schema, nextData);
  });
  return changed ? new ArrowTable(table.schema, batches) : table;
}

async function serializeTableToBuffer(table: ArrowTable): Promise<Buffer> {
  table = shareDictionaries(materializeViewColumns(table));
  validateBlobSchema(table.schema);
  const writer = RecordBatchFileWriter.writeAll(prepareTableForIpc(table));
  return ipcBuffer(writer);
}

/**
 * Serialize an Arrow Table into a buffer using the Arrow IPC File serialization
 *
 * This function will apply `embeddings` to the table in a manner similar to
 * `convertToTable`.
 *
 * `schema` is required if the table is empty
 */
export async function fromDataToBuffer(
  data: Data,
  embeddings?: EmbeddingFunctionConfig,
  schema?: Schema,
  internalOptions?: {
    schemaTrusted?: boolean;
    embeddingCache?: TableEmbeddingFunctionCache;
  },
): Promise<Buffer> {
  if (schema !== undefined && schema !== null) {
    schema = sanitizeSchema(schema);
  }
  if (isArrowTable(data)) {
    const table = sanitizeTable(data);
    // If we have a schema with embedding functions, we need to ensure all columns exist
    // before applying embeddings, since applyEmbeddingsFromMetadata expects all columns
    // to be present in the table
    if (schema && schema.metadata?.has("embedding_functions")) {
      const names = new Set(schema.fields.map((field) => field.name));
      const unknown = table.schema.fields.find(({ name }) => !names.has(name));
      if (unknown !== undefined) {
        throw new Error(`Found field not in schema: ${unknown.name}`);
      }
      const alignedTable = alignTableToSchema(table, schema);
      // Backfill in the write schema's type so new embeddings do not lose
      // precision in the input column's type before the native write.
      return serializeTableToBuffer(
        await applyEmbeddings(alignedTable, embeddings, schema, {
          useDestinationVectorType: true,
          embeddingCache: internalOptions?.embeddingCache,
        }),
      );
    } else {
      return fromTableToBuffer(table, embeddings, schema);
    }
  } else {
    const table = await convertToTable(
      data,
      embeddings,
      { schema },
      internalOptions,
    );
    return fromTableToBuffer(table);
  }
}

/**
 * Read a single record batch from a buffer.
 *
 * Returns null if the buffer does not contain a record batch
 */
export async function fromBufferToRecordBatch(
  data: Buffer,
): Promise<RecordBatch | null> {
  const iter = await RecordBatchFileReader.readAll(Buffer.from(data)).next()
    .value;
  const recordBatch = iter?.next().value;
  return recordBatch || null;
}

/**
 * Create a buffer containing a single record batch
 */
export async function fromRecordBatchToBuffer(
  batch: RecordBatch,
): Promise<Buffer> {
  // Arrow writers require data types from their own library instance.
  const table = prepareTableForIpc(
    materializeViewColumns(
      sanitizeTable({ schema: batch.schema, batches: [batch] }),
    ),
  );
  const writer = new RecordBatchFileWriter().writeAll(table);
  return ipcBuffer(writer);
}

/**
 * Create a buffer containing a single record batch using the Arrow IPC Stream
 * serialization. Each call produces a self-contained Stream message (schema +
 * batch + EOS) suitable for incremental decode by `arrow_ipc::reader::StreamReader`.
 */
export async function fromRecordBatchToStreamBuffer(
  batch: RecordBatch,
): Promise<Buffer> {
  // Arrow writers require data types from their own library instance.
  const table = prepareTableForIpc(
    materializeViewColumns(
      sanitizeTable({ schema: batch.schema, batches: [batch] }),
    ),
  );
  const writer = RecordBatchStreamWriter.writeAll(table);
  return ipcBuffer(writer);
}

/**
 * Serialize an Arrow Table into a buffer using the Arrow IPC Stream serialization
 *
 * This function will apply `embeddings` to the table in a manner similar to
 * `convertToTable`.
 *
 * `schema` is required if the table is empty
 */
export async function fromTableToStreamBuffer(
  table: ArrowTable,
  embeddings?: EmbeddingFunctionConfig,
  schema?: SchemaLike,
): Promise<Buffer> {
  if (schema !== undefined && schema !== null) {
    schema = sanitizeSchema(schema);
  }
  const sanitized = sanitizeTable(table);
  const tableWithEmbeddings = prepareTableForIpc(
    materializeViewColumns(
      await applyEmbeddings(sanitized, embeddings, schema),
    ),
  );
  const writer = RecordBatchStreamWriter.writeAll(tableWithEmbeddings);
  return ipcBuffer(writer);
}

/**
 * `schema` with the column types that `source` really has.  Labeling a column's
 * buffers with another type does not convert them, it makes readers
 * misinterpret them.  LanceDB casts the columns to the table's types on write.
 */
function withSourceTypes(schema: Schema, source: Schema): Schema {
  const types = new Map(source.fields.map((f) => [f.name, f.type]));
  const fields = schema.fields.map((field) => {
    const type = types.get(field.name);
    return type === undefined || type === field.type
      ? field
      : new Field(field.name, type, field.nullable, field.metadata);
  });
  return new Schema(fields, schema.metadata);
}

/**
 * Build an Arrow table from named vectors without reordering their values.
 * The columns keep their own types, see `withSourceTypes`.
 */
function tableFromNamedColumns(
  schema: Schema,
  columns: Record<string, Vector>,
): ArrowTable {
  // Arrow pairs an explicit schema with vectors in JavaScript property order,
  // which moves integer-like names before other names. Only take that fast
  // path if it already agrees with the schema.
  const names = Object.keys(columns);
  const table = new ArrowTable(columns);
  if (
    names.length === schema.fields.length &&
    names.every((name, index) => name === schema.fields[index].name)
  ) {
    return new ArrowTable(withSourceTypes(schema, table.schema), columns);
  }
  return alignTable(table, schema);
}

/**
 * Reorder the columns in `batch` so that they agree with the field order in `schema`
 *
 * The types in `schema` must be those of the columns, see `withSourceTypes`.
 */
function alignBatch(batch: RecordBatch, schema: Schema): RecordBatch {
  const indices = new Map<string, number>();
  for (const [index, field] of batch.schema.fields.entries()) {
    if (!indices.has(field.name)) {
      indices.set(field.name, index);
    }
  }
  const alignedChildren = [];
  for (const field of schema.fields) {
    const indexInBatch = indices.get(field.name);
    if (indexInBatch === undefined) {
      throw new Error(
        `The column ${field.name} was not found in the Arrow Table`,
      );
    }
    alignedChildren.push(batch.data.children[indexInBatch]);
  }
  const newData = makeData({
    type: new Struct(schema.fields),
    length: batch.numRows,
    nullCount: batch.nullCount,
    children: alignedChildren as unknown as ArrowData<DataType>[],
  });
  return new RecordBatch(schema, newData);
}

/**
 * Reorder the columns in `table` so that they agree with the field order in `schema`
 */
function alignTable(table: ArrowTable, schema: Schema): ArrowTable {
  schema = withSourceTypes(schema, table.schema);
  const alignedBatches = table.batches.map((batch) =>
    alignBatch(batch, schema),
  );
  return new ArrowTable(schema, alignedBatches);
}

/**
 * Create an empty table with the given schema
 */
export function createEmptyTable(schema: Schema): ArrowTable {
  return new ArrowTable(sanitizeSchema(schema));
}

function validateSchemaEmbeddings(
  schema: Schema,
  data: Array<Record<string, unknown>>,
  embeddings: EmbeddingFunctionConfig | undefined,
): Schema {
  const fields = [];
  const missingEmbeddingFields = [];

  // First we check if the field is a `FixedSizeList`
  // Then we check if the data contains the field
  // if it does not, we add it to the list of missing embedding fields
  // Finally, we check if those missing embedding fields are `this._embeddings`
  // if they are not, we throw an error
  for (let field of schema.fields) {
    if (isFixedSizeList(field.type)) {
      field = sanitizeField(field);
      if (data.length !== 0 && data?.[0]?.[field.name] === undefined) {
        // Check if there's an embedding function registered for this field
        let hasEmbeddingFunction = false;

        // Check schema metadata for embedding functions
        if (schema.metadata.has("embedding_functions")) {
          const entries = parseEmbeddingMetadata(
            schema.metadata.get("embedding_functions")!,
          );
          if (entries.some((f) => f.vectorColumn === field.name)) {
            hasEmbeddingFunction = true;
          }
        }

        // Check passed embedding function parameter
        if (embeddings && embeddings.vectorColumn === field.name) {
          hasEmbeddingFunction = true;
        }

        // If the field is nullable AND there's no embedding function, allow undefined/omitted values
        if (field.nullable && !hasEmbeddingFunction) {
          fields.push(field);
        } else {
          // Either not nullable OR has embedding function - require explicit values
          if (hasEmbeddingFunction) {
            // Don't add to missingEmbeddingFields since this is expected to be filled by embedding function
            fields.push(field);
          } else {
            missingEmbeddingFields.push(field);
          }
        }
      } else {
        fields.push(field);
      }
    } else {
      fields.push(field);
    }
  }

  if (missingEmbeddingFields.length > 0 && embeddings === undefined) {
    throw new Error(
      `Table has embeddings: "${missingEmbeddingFields
        .map((f) => f.name)
        .join(",")}", but no embedding function was provided`,
    );
  }

  return new Schema(fields, schema.metadata);
}

/**
 * Ensures that all nested fields defined in the schema exist in the data,
 * filling missing fields with null values.  Fields that the schema does not
 * define are kept, so that schema inference rejects them.
 */
export function ensureNestedFieldsExist(
  data: Array<Record<string, unknown>>,
  schema: Schema,
): Array<Record<string, unknown>> {
  return data.map((input) => {
    const row = readStructRow(input);
    const completeRow: Record<string, unknown> =
      row === input ? { ...row } : row;

    for (const field of schema.fields) {
      const value = hasField(row, field.name) ? row[field.name] : undefined;
      setOwnProperty(completeRow, field.name, completeValue(value, field));
    }

    return completeRow;
  });
}

/**
 * Blob fields are Arrow structs, but their values are bytes, URIs, or
 * `{ data } | { uri }` inputs that the blob coercion in `makeArrowTable`
 * handles, so they must not be filled in like ordinary structs.
 */
function isPlainStructField(field: Field): boolean {
  return field.type.constructor.name === "Struct" && !isBlobField(field);
}

/** Whether a struct of nulls would put a null in a non-nullable field. */
function hasRequiredLeaf(field: Field): boolean {
  return isPlainStructField(field)
    ? (field.type as Struct).children.some(hasRequiredLeaf)
    : !field.nullable;
}

/** Returns `value` with each field that its struct type is missing set to null. */
function completeValue(value: unknown, field: Field): unknown {
  if (!isPlainStructField(field)) {
    return value === undefined ? null : value;
  }
  const structType = field.type as Struct;
  if (value === undefined) {
    if (hasRequiredLeaf(field)) {
      return null;
    }
    // Keep a missing struct valid while filling each of its children with
    // null. This is distinct from an explicitly null struct value.
    return ensureStructFieldsExist({}, structType);
  }
  if (isStructValue(value)) {
    return ensureStructFieldsExist(value, structType);
  }
  if (isPlainMap(value)) {
    const completeMap = new Map(value);
    for (const child of structType.children) {
      completeMap.set(child.name, completeValue(value.get(child.name), child));
    }
    return completeMap;
  }
  // Any other value is left for schema inference to reject, rather than being
  // turned into a struct of nulls.
  return value;
}

/** Whether `value` is a plain record or a struct row. */
function isStructValue(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return (
    prototype === Object.prototype || prototype === null || isStructRow(value)
  );
}

/**
 * Recursively ensures that all fields in a struct type exist in the data,
 * filling missing fields with null values.
 */
function ensureStructFieldsExist(
  input: Record<string, unknown>,
  structType: Struct,
): Record<string, unknown> {
  const data = readStructRow(input);
  const completeStruct: Record<string, unknown> =
    data === input ? { ...data } : data;

  for (const childField of structType.children) {
    const value = hasField(data, childField.name)
      ? data[childField.name]
      : undefined;
    setOwnProperty(
      completeStruct,
      childField.name,
      completeValue(value, childField),
    );
  }

  return completeStruct;
}

interface JsonDataType {
  type: string;
  fields?: JsonField[];
  length?: number;
}

interface JsonField {
  name: string;
  type: JsonDataType;
  nullable: boolean;
  metadata: Record<string, string>;
}

// Lance spells time units as "s", "ms", "us" and "ns", not as arrow's
// numeric `TimeUnit` enum values.
function timeUnitToJson(unit: TimeUnit): string {
  switch (unit) {
    case TimeUnit.SECOND:
      return "s";
    case TimeUnit.MILLISECOND:
      return "ms";
    case TimeUnit.MICROSECOND:
      return "us";
    case TimeUnit.NANOSECOND:
      return "ns";
  }
  throw new Error(`Unsupported time unit: ${unit}`);
}

// Matches format of https://github.com/lancedb/lance/blob/main/rust/lance/src/arrow/json.rs
export function dataTypeToJson(dataType: DataType): JsonDataType {
  if (isLargeList(dataType)) {
    return {
      type: "large_list",
      fields: [fieldToJson((dataType as List).children[0])],
    };
  }
  switch (dataType.typeId) {
    // For primitives, matches https://github.com/lancedb/lance/blob/e12bb9eff2a52f753668d4b62c52e4d72b10d294/rust/lance-core/src/datatypes.rs#L185
    case Type.Null:
      return { type: "null" };
    case Type.Bool:
      return { type: "bool" };
    case Type.Int8:
      return { type: "int8" };
    case Type.Int16:
      return { type: "int16" };
    case Type.Int32:
      return { type: "int32" };
    case Type.Int64:
      return { type: "int64" };
    case Type.Uint8:
      return { type: "uint8" };
    case Type.Uint16:
      return { type: "uint16" };
    case Type.Uint32:
      return { type: "uint32" };
    case Type.Uint64:
      return { type: "uint64" };
    case Type.Int: {
      const bitWidth = (dataType as Int).bitWidth;
      const signed = (dataType as Int).isSigned;
      const prefix = signed ? "" : "u";
      return { type: `${prefix}int${bitWidth}` };
    }
    case Type.Float: {
      switch ((dataType as Float).precision) {
        case Precision.HALF:
          return { type: "halffloat" };
        case Precision.SINGLE:
          return { type: "float" };
        case Precision.DOUBLE:
          return { type: "double" };
      }
      throw Error("Unsupported float precision");
    }
    case Type.Float16:
      return { type: "halffloat" };
    case Type.Float32:
      return { type: "float" };
    case Type.Float64:
      return { type: "double" };
    case Type.Utf8:
      return { type: "string" };
    case Type.Binary:
      return { type: "binary" };
    case Type.LargeUtf8:
      return { type: "large_string" };
    case Type.LargeBinary:
      return { type: "large_binary" };
    case Type.List:
      return {
        type: "list",
        fields: [fieldToJson((dataType as List).children[0])],
      };
    case Type.FixedSizeList: {
      const fixedSizeList = dataType as FixedSizeList;
      return {
        type: "fixed_size_list",
        fields: [fieldToJson(fixedSizeList.children[0])],
        length: fixedSizeList.listSize,
      };
    }
    case Type.Struct:
      return {
        type: "struct",
        fields: (dataType as Struct).children.map(fieldToJson),
      };
    case Type.Date: {
      const unit = (dataType as Date_).unit;
      return {
        type: unit === DateUnit.DAY ? "date32:day" : "date64:ms",
      };
    }
    case Type.Time: {
      const time = dataType as Time;
      return { type: `time${time.bitWidth}:${timeUnitToJson(time.unit)}` };
    }
    case Type.TimeSecond:
      return { type: "time32:s" };
    case Type.TimeMillisecond:
      return { type: "time32:ms" };
    case Type.TimeMicrosecond:
      return { type: "time64:us" };
    case Type.TimeNanosecond:
      return { type: "time64:ns" };
    case Type.Timestamp: {
      const timestamp = dataType as Timestamp;
      const timezone = timestamp.timezone || "-";
      return {
        type: `timestamp:${timeUnitToJson(timestamp.unit)}:${timezone}`,
      };
    }
    case Type.Decimal: {
      const decimal = dataType as Decimal;
      return {
        type: `decimal:${decimal.bitWidth}:${decimal.precision}:${decimal.scale}`,
      };
    }
    case Type.Duration: {
      const duration = dataType as Duration;
      return { type: `duration:${timeUnitToJson(duration.unit)}` };
    }
    case Type.FixedSizeBinary: {
      const byteWidth = (dataType as FixedSizeBinary).byteWidth;
      return { type: "fixed_size_binary", length: byteWidth };
    }
    case Type.Dictionary: {
      const dict = dataType as Dictionary;
      const indexType = dataTypeToJson(dict.indices);
      const valueType = dataTypeToJson(dict.valueType);
      return {
        type: `dict:${valueType.type}:${indexType.type}:false`,
      };
    }
    // Arrow 21 view types (BinaryView = 23, Utf8View = 24); use numeric IDs so
    // the package still compiles against apache-arrow 15-20.
    case 23 as Type:
      return { type: "binary_view" };
    case 24 as Type:
      return { type: "string_view" };
  }
  throw new Error("Unsupported data type");
}

function fieldToJson(field: Field): JsonField {
  const metadata = sanitizeMetadata(field.metadata);
  return {
    name: field.name,
    type: dataTypeToJson(field.type),
    nullable: field.nullable,
    metadata: metadata ? Object.fromEntries(metadata) : {},
  };
}

/**
 * Give `table` the columns of `targetSchema`, filling the missing ones with
 * nulls.  Vector columns that an embedding function will fill are left out.
 */
function alignTableToSchema(
  table: ArrowTable,
  targetSchema: Schema,
): ArrowTable {
  const embedded = new Set(
    parseEmbeddingMetadata(
      targetSchema.metadata.get("embedding_functions")!,
    ).map(({ vectorColumn }) => vectorColumn),
  );
  const fields: Field[] = [];
  const columns: Record<string, Vector> = Object.create(null);
  const sourceFields = new Map(
    table.schema.fields.map((field) => [field.name, field]),
  );

  for (const field of targetSchema.fields) {
    const existing = table.getChild(field.name);
    if (existing === null && embedded.has(field.name)) {
      continue;
    }
    const sourceField = sourceFields.get(field.name);
    // Keep the input declaration until applyEmbeddings can validate it.
    fields.push(
      sourceField === undefined
        ? field
        : new Field(
            field.name,
            field.type,
            field.nullable,
            sourceField.metadata,
          ),
    );
    columns[field.name] = existing ?? createNullVector(field, table.numRows);
  }

  return tableFromNamedColumns(
    new Schema(fields, targetSchema.metadata),
    columns,
  );
}

/** The column that `numRows` records without a value for `field` produce. */
function createNullVector(field: Field, numRows: number): Vector {
  const [row] = ensureNestedFieldsExist([{}], new Schema([field]));
  return transposeData(new Array(numRows).fill(row), field);
}

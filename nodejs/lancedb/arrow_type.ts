// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  DataType,
  Float16,
  Float32,
  Float64,
  Int8,
  Int16,
  Int32,
  Uint8,
  Uint16,
  Uint32,
} from "apache-arrow";

const TYPED_ARRAY_PROTOTYPE: object = Object.getPrototypeOf(
  Int8Array.prototype,
);
const TYPED_ARRAY_TAG = Object.getOwnPropertyDescriptor(
  TYPED_ARRAY_PROTOTYPE,
  Symbol.toStringTag,
)!.get!;
const TYPED_ARRAY_LENGTH = Object.getOwnPropertyDescriptor(
  TYPED_ARRAY_PROTOTYPE,
  "length",
)!.get!;

/** Arrow 15–20 do not expose the LargeList predicate. */
export function isLargeList(type: DataType): boolean {
  return (
    "isLargeList" in DataType &&
    typeof DataType.isLargeList === "function" &&
    DataType.isLargeList(type)
  );
}

/** `Type.BinaryView`, which Arrow 15–20 do not define. */
export const BINARY_VIEW_TYPE_ID = 23;

/** Whether a type stores bytes, of any length or of a fixed one. */
export function isBytesType(type: DataType): boolean {
  return (
    DataType.isBinary(type) ||
    DataType.isLargeBinary(type) ||
    DataType.isFixedSizeBinary(type) ||
    (type.typeId as number) === BINARY_VIEW_TYPE_ID
  );
}

/** `Type.Utf8View`, which Arrow 15–20 do not define. */
export const UTF8_VIEW_TYPE_ID = 24;

/** Whether a type stores UTF-8 strings. */
export function isStringType(type: DataType): boolean {
  return (
    DataType.isUtf8(type) ||
    DataType.isLargeUtf8(type) ||
    (type.typeId as number) === UTF8_VIEW_TYPE_ID
  );
}

/** Whether a value is a vector, of any copy or version of Arrow. */
export function isArrowVector(value: unknown): value is Iterable<unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const vector = value as Partial<Record<string | symbol, unknown>>;
  return (
    typeof vector.length === "number" &&
    typeof vector.get === "function" &&
    typeof vector[Symbol.iterator] === "function"
  );
}

function elementTypeForTag(tag: string): DataType | undefined {
  switch (tag) {
    case "Float16Array":
      return new Float16();
    case "Float32Array":
      return new Float32();
    case "Float64Array":
      return new Float64();
    case "Uint8Array":
      return new Uint8();
    case "Uint16Array":
      return new Uint16();
    case "Uint32Array":
      return new Uint32();
    case "Int8Array":
      return new Int8();
    case "Int16Array":
      return new Int16();
    case "Int32Array":
      return new Int32();
    default:
      return undefined;
  }
}

/**
 * Map a JS TypedArray instance to the corresponding Arrow element type and
 * length. Returns undefined when the view is not a supported TypedArray.
 */
export function typedArrayToArrowType(
  value: ArrayBufferView,
): { elementType: DataType; length: number } | undefined {
  if (!ArrayBuffer.isView(value) || Buffer.isBuffer(value)) {
    return undefined;
  }
  const tag = TYPED_ARRAY_TAG.call(value) as string | undefined;
  if (tag === undefined) {
    return undefined;
  }
  const elementType = elementTypeForTag(tag);
  if (elementType === undefined) {
    return undefined;
  }
  return {
    elementType,
    length: TYPED_ARRAY_LENGTH.call(value) as number,
  };
}

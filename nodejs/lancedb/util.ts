// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  isAnyArrayBuffer,
  isDate,
  isFloat32Array,
  isUint8Array,
} from "node:util/types";
import { DataType, DateUnit, TimeUnit, type Vector } from "apache-arrow";
import { isArrowVector, isLargeList } from "./arrow_type";

export type IntoSql =
  | string
  | number
  | boolean
  | null
  | Date
  | ArrayBufferLike
  | Buffer
  | Uint8Array
  | IntoSql[]
  | { [key: string]: IntoSql | undefined };

const INT64_MIN = -(1n << 63n);
const INT64_MAX = (1n << 63n) - 1n;
const UINT64_MAX = (1n << 64n) - 1n;

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto === null) {
    return true;
  }
  return (
    Object.getPrototypeOf(proto) === null &&
    Object.prototype.toString.call(value) === "[object Object]"
  );
}

/** Struct keys and extended dates require the destination schema. */
export function needsDestinationType(value: unknown): boolean {
  if (isDate(value)) {
    const year = Date.prototype.getUTCFullYear.call(value);
    return year < 0 || year > 9999;
  }
  if (Array.isArray(value)) {
    return value.some(needsDestinationType);
  }
  return isPlainObject(value);
}

export function toSQL(
  value: IntoSql | bigint | Float32Array | Vector,
  type?: DataType,
): string {
  if (isArrowVector(value)) {
    return arrowVectorToSql(value as Vector);
  }
  if (typeof value === "bigint") {
    if (value < INT64_MIN || value > UINT64_MAX) {
      throw new RangeError("bigint update value must fit in a 64-bit integer");
    }
    // Casting decimal text also keeps Int64's minimum out of the SQL float path.
    return `CAST('${value}' AS ${value > INT64_MAX ? "BIGINT UNSIGNED" : "BIGINT"})`;
  }
  if (isFloat32Array(value)) {
    const elements = Array.from(
      Float32Array.prototype.values.call(value),
      (element) => {
        if (!Number.isFinite(element)) {
          throw new RangeError(
            "Float32Array update values must contain only finite numbers",
          );
        }
        return toFloatLiteral(element);
      },
    );
    return `[${elements.join(", ")}]`;
  }
  return toSqlLiteral(value, type);
}

/** A float literal for every element keeps SQL array inference independent of magnitude. */
function toFloatLiteral(value: number): string {
  return Object.is(value, -0) ? "-0.0" : value.toExponential();
}

/**
 * Whether a SQL literal would lose the type of a value, at any depth.  Arrow
 * returns dates, times, timestamps and durations as numbers without their unit.
 */
function losesTypeInSql(type: DataType): boolean {
  if (DataType.isDictionary(type)) {
    return losesTypeInSql(type.dictionary);
  }
  return (
    DataType.isDate(type) ||
    DataType.isTime(type) ||
    DataType.isTimestamp(type) ||
    DataType.isDuration(type) ||
    DataType.isInterval(type) ||
    DataType.isDecimal(type) ||
    DataType.isStruct(type) ||
    DataType.isMap(type) ||
    DataType.isUnion(type) ||
    // The item type of a list.
    (type.children ?? []).some((child) => losesTypeInSql(child.type))
  );
}

const HEX_LITERAL = /^X'[0-9a-f]*'$/;

/**
 * DataFusion's `make_array` cannot unify untyped `NULL` with `Binary`.
 * Cast `NULL` elements when every non-null element is a binary literal.
 */
function typeBinaryNulls(elements: string[]): boolean {
  let hasNull = false;
  let hasBinary = false;
  for (const element of elements) {
    if (element === "NULL") {
      hasNull = true;
    } else if (HEX_LITERAL.test(element)) {
      hasBinary = true;
    } else {
      return false;
    }
  }
  if (!hasNull || !hasBinary) {
    return false;
  }
  for (let i = 0; i < elements.length; i++) {
    if (elements[i] === "NULL") {
      elements[i] = "arrow_cast(NULL, 'Binary')";
    }
  }
  return true;
}

/**
 * Write a list value that a query returned, which is an Arrow vector.
 *
 * The type decides what is rejected, so that a list which is empty or holds only
 * nulls is treated like any other list of the column.
 */
function arrowVectorToSql(vector: Vector): string {
  const type = DataType.isDictionary(vector.type)
    ? vector.type.dictionary
    : vector.type;
  const unsupported = () =>
    new Error(
      `Cannot update a column from an Arrow vector of ${type}. ` +
        "Write the row with mergeInsert, or use valuesSql.",
    );
  if (losesTypeInSql(type)) {
    throw unsupported();
  }
  // Lance only accepts literals inside brackets, see `toSqlLiteral`.
  let hasExpression = false;
  const elements = Array.from(vector as Iterable<unknown>, (item) => {
    if (isArrowVector(item)) {
      hasExpression = true;
      return arrowVectorToSql(item as Vector);
    }
    if (typeof item === "bigint" && DataType.isInt(type)) {
      hasExpression = true;
      return `CAST('${item}' AS ${type.isSigned ? "BIGINT" : "BIGINT UNSIGNED"})`;
    }
    if (typeof item === "number" && DataType.isFloat(type)) {
      if (Number.isFinite(item)) {
        return toFloatLiteral(item);
      }
      hasExpression = true;
      return toSqlLiteral(item);
    }
    if (
      item === null ||
      typeof item === "string" ||
      typeof item === "boolean" ||
      isUint8Array(item) ||
      (typeof item === "number" && DataType.isInt(type))
    ) {
      return toSqlLiteral(item);
    }
    throw unsupported();
  });
  if (typeBinaryNulls(elements)) {
    hasExpression = true;
  }
  const rendered = elements.join(", ");
  return hasExpression ? `make_array(${rendered})` : `[${rendered}]`;
}

function isTemporalColumn(type: DataType | undefined): boolean {
  return (
    type !== undefined && (DataType.isDate(type) || DataType.isTimestamp(type))
  );
}

function temporalCastType(type: DataType | undefined): string | undefined {
  if (type === undefined) return undefined;
  if (DataType.isDate(type)) {
    return type.unit === DateUnit.DAY ? "Date32" : "Date64";
  }
  if (DataType.isTimestamp(type)) {
    const unit = ["Second", "Millisecond", "Microsecond", "Nanosecond"][
      type.unit
    ];
    const zone =
      type.timezone == null ? "None" : `Some(${JSON.stringify(type.timezone)})`;
    return `Timestamp(${unit}, ${zone})`;
  }
  return undefined;
}

function toSqlLiteral(
  value: IntoSql,
  type?: DataType,
  shape?: ValueShape,
): string {
  if (typeof value === "string") {
    return `'${value.replace(/'/g, "''")}'`;
  } else if (typeof value === "number") {
    // toString() gives "NaN" / "Infinity", which SQL reads as column names.
    if (Number.isNaN(value)) {
      return "CAST('NaN' AS DOUBLE)";
    } else if (!Number.isFinite(value)) {
      return value > 0
        ? "CAST('Infinity' AS DOUBLE)"
        : "CAST('-Infinity' AS DOUBLE)";
    }
    return Object.is(value, -0) ? "-0.0" : value.toString();
  } else if (typeof value === "boolean") {
    return value ? "TRUE" : "FALSE";
  } else if (value === null) {
    return "NULL";
  } else if (isDate(value)) {
    const iso = Date.prototype.toISOString.call(value);
    if (isTemporalColumn(type)) {
      // Use a typed epoch literal to bypass Arrow's four-digit year parser.
      const millis = Date.prototype.getTime.call(value);
      if (
        type !== undefined &&
        DataType.isTimestamp(type) &&
        type.unit === TimeUnit.SECOND
      ) {
        // Ingestion floors fractional seconds, including before the epoch.
        return `arrow_cast(${Math.floor(millis / 1000)}, 'Timestamp(Second, Some("UTC"))')`;
      }
      return `arrow_cast(${millis}, 'Timestamp(Millisecond, Some("UTC"))')`;
    }
    return `'${iso}'`;
  } else if (Array.isArray(value)) {
    const childType =
      type !== undefined &&
      (DataType.isList(type) ||
        DataType.isFixedSizeList(type) ||
        isLargeList(type))
        ? type.children[0].type
        : undefined;
    const temporalType = temporalCastType(childType);
    const elementShape = mergeShape(
      shape?.kind === "list" ? shape.element : undefined,
      collectArrayElementShape(value),
    );
    const elements = value.map((item) => {
      const literal = toSqlLiteral(item, childType, elementShape);
      // make_array needs a common type even when a date list mixes typed
      // Date expressions, ISO strings, and nulls.
      return temporalType === undefined
        ? literal
        : `arrow_cast(${literal}, ${toSqlLiteral(temporalType)})`;
    });
    // Lance only accepts literals inside brackets. Nested arrays, structs, and
    // casts for non-finite numbers or binary nulls are expressions.
    const hasExpression =
      temporalType !== undefined ||
      typeBinaryNulls(elements) ||
      value.some(
        (item) =>
          Array.isArray(item) ||
          isPlainObject(item) ||
          (typeof item === "number" && !Number.isFinite(item)),
      );
    const rendered = elements.join(", ");
    return hasExpression ? `make_array(${rendered})` : `[${rendered}]`;
  } else if (Buffer.isBuffer(value)) {
    return `X'${value.toString("hex")}'`;
  } else if (isUint8Array(value)) {
    return `X'${Buffer.from(
      value.buffer,
      value.byteOffset,
      value.byteLength,
    ).toString("hex")}'`;
  } else if (isAnyArrayBuffer(value)) {
    return `X'${Buffer.from(value).toString("hex")}'`;
  } else if (isPlainObject(value)) {
    return plainObjectToSql(
      value,
      type,
      shape?.kind === "struct" ? shape : undefined,
    );
  } else {
    throw new Error(
      `Unsupported value type: ${typeof value} value: (${value})`,
    );
  }
}

type ValueShape =
  | { kind: "struct"; fields: Map<string, ValueShape | undefined> }
  | { kind: "list"; element: ValueShape | undefined };

function inferValueShape(value: unknown): ValueShape | undefined {
  if (Array.isArray(value)) {
    const element = collectArrayElementShape(value);
    return element === undefined ? undefined : { kind: "list", element };
  }
  if (isPlainObject(value)) {
    const keys = Object.keys(value);
    if (keys.length === 0) {
      return undefined;
    }
    const fields = new Map<string, ValueShape | undefined>();
    for (const key of keys) {
      fields.set(key, inferValueShape(value[key]));
    }
    return { kind: "struct", fields };
  }
  return undefined;
}

function mergeShape(
  a: ValueShape | undefined,
  b: ValueShape | undefined,
): ValueShape | undefined {
  if (a === undefined) return b;
  if (b === undefined) return a;
  if (a.kind === "struct" && b.kind === "struct") {
    const fields = new Map(a.fields);
    for (const [key, bField] of b.fields) {
      fields.set(key, mergeShape(fields.get(key), bField));
    }
    return { kind: "struct", fields };
  }
  if (a.kind === "list" && b.kind === "list") {
    return { kind: "list", element: mergeShape(a.element, b.element) };
  }
  return undefined;
}

function collectArrayElementShape(items: unknown[]): ValueShape | undefined {
  let shape: ValueShape | undefined;
  for (const item of items) {
    shape = mergeShape(shape, inferValueShape(item));
  }
  return shape;
}

function plainObjectToSql(
  value: Record<string, IntoSql | undefined>,
  type?: DataType,
  shape?: Extract<ValueShape, { kind: "struct" }>,
): string {
  const ownKeys = Object.keys(value);
  if (ownKeys.length === 0) {
    throw new Error(
      `Unsupported value type: ${typeof value} value: (${Object.prototype.toString.call(value)})`,
    );
  }
  if (type !== undefined && !DataType.isStruct(type)) {
    throw new Error("Object update requires a struct destination");
  }
  const children = type?.children;
  if (children !== undefined) {
    for (const key of ownKeys) {
      if (!children.some((field) => field.name === key)) {
        throw new Error(`Unknown struct field '${key}'`);
      }
    }
  }
  // Some list casts match struct fields by position, including omitted fields.
  const objectKeys =
    children?.map((field) => field.name) ??
    (shape !== undefined ? Array.from(shape.fields.keys()) : ownKeys);
  const args = objectKeys.flatMap((key) => {
    const childType = children?.find((field) => field.name === key)?.type;
    const childShape = shape?.fields.get(key);
    const entryValue = Object.prototype.hasOwnProperty.call(value, key)
      ? value[key]
      : undefined;
    const literal = toSqlLiteral(
      entryValue === undefined ? null : (entryValue as IntoSql),
      childType,
      childShape,
    );
    const temporalType =
      shape !== undefined ? temporalCastType(childType) : undefined;
    return [
      toSqlLiteral(key),
      temporalType === undefined
        ? literal
        : `arrow_cast(${literal}, ${toSqlLiteral(temporalType)})`,
    ];
  });
  return `named_struct(${args.join(", ")})`;
}

export function packBits(data: Array<number>): Array<number> {
  const packed = Array(data.length >> 3).fill(0);
  for (let i = 0; i < data.length; i++) {
    const byte = i >> 3;
    const bit = i & 7;
    packed[byte] |= data[i] << bit;
  }
  return packed;
}

export class TTLCache {
  // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  private readonly cache: Map<string, { value: any; expires: number }>;

  /**
   * @param ttl Time to live in milliseconds
   */
  constructor(private readonly ttl: number) {
    this.cache = new Map();
  }

  // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  get(key: string): any | undefined {
    const entry = this.cache.get(key);
    if (entry === undefined) {
      return undefined;
    }

    if (entry.expires < Date.now()) {
      this.cache.delete(key);
      return undefined;
    }

    return entry.value;
  }

  // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  set(key: string, value: any): void {
    this.cache.set(key, { value, expires: Date.now() + this.ttl });
  }

  delete(key: string): void {
    this.cache.delete(key);
  }
}

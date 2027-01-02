// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { isDate } from "node:util/types";
import { bindErrorTranslator } from "./errors";
import {
  Expr as NativeExpr,
  col as nativeCol,
  func as nativeFunc,
  lit as nativeLit,
  litBool as nativeLitBool,
  litInt as nativeLitInt,
} from "./native.js";

export { Expr as NativeExpr } from "./native";

/** Values accepted by expression operators. */
export type ExprLike = Expr | string | number | bigint | boolean | Date;

// Numeric literals by value, so that neg() can return a literal that still
// takes the type of the column it is compared with.
const numericLiterals = new WeakMap<Expr, number>();

function coerce(value: ExprLike): Expr {
  if (value instanceof Expr) {
    return value;
  }
  if (typeof value === "string") {
    return lit(value);
  }
  if (typeof value === "boolean") {
    return litBool(value);
  }
  if (typeof value === "number" || typeof value === "bigint" || isDate(value)) {
    return lit(value);
  }
  throw new TypeError(`Unsupported literal type: ${typeof value}`);
}

/**
 * A SQL expression backed by the shared LanceDB expression builder.
 *
 * @example
 * ```ts
 * table.query().where(col("firstName").eq("Alice")).toArray();
 * ```
 */
export class Expr {
  inner: NativeExpr;

  constructor(inner: NativeExpr) {
    this.inner = bindErrorTranslator(inner);
  }

  /** Compare for equality. */
  eq(other: ExprLike): Expr {
    return new Expr(this.inner.eq(coerce(other).inner));
  }

  /** Compare for inequality. */
  ne(other: ExprLike): Expr {
    return new Expr(this.inner.ne(coerce(other).inner));
  }

  /** Compare for less than. */
  lt(other: ExprLike): Expr {
    return new Expr(this.inner.lt(coerce(other).inner));
  }

  /** Compare for less than or equal to. */
  lte(other: ExprLike): Expr {
    return new Expr(this.inner.lte(coerce(other).inner));
  }

  /** Compare for greater than. */
  gt(other: ExprLike): Expr {
    return new Expr(this.inner.gt(coerce(other).inner));
  }

  /** Compare for greater than or equal to. */
  gte(other: ExprLike): Expr {
    return new Expr(this.inner.gte(coerce(other).inner));
  }

  /** Combine two predicates with AND. */
  and(other: Expr): Expr {
    return new Expr(this.inner.and(other.inner));
  }

  /** Combine two predicates with OR. */
  or(other: Expr): Expr {
    return new Expr(this.inner.or(other.inner));
  }

  /** Negate this predicate. */
  not(): Expr {
    return new Expr(this.inner.not());
  }

  /** Add a value. */
  add(other: ExprLike): Expr {
    return new Expr(this.inner.add(coerce(other).inner));
  }

  /** Subtract a value. */
  sub(other: ExprLike): Expr {
    return new Expr(this.inner.sub(coerce(other).inner));
  }

  /** Multiply by a value. */
  mul(other: ExprLike): Expr {
    return new Expr(this.inner.mul(coerce(other).inner));
  }

  /** Divide by a value. */
  div(other: ExprLike): Expr {
    return new Expr(this.inner.div(coerce(other).inner));
  }

  /**
   * Remainder after dividing by a value. As in SQL, the result takes the sign
   * of the left side: where `x` is -7, `col("x").mod(3)` is -1, not 2.
   *
   * @example
   * ```ts
   * import { col } from "@lancedb/lancedb";
   * const even = col("id").mod(2).eq(0);
   * ```
   */
  mod(other: ExprLike): Expr {
    return new Expr(this.inner.modulo(coerce(other).inner));
  }

  /**
   * Negate a number. A negated numeric literal stays a literal, so it still
   * takes the type of the column it is compared with.
   *
   * @example
   * ```ts
   * import { col } from "@lancedb/lancedb";
   * const positive = col("change").neg().gt(0);
   * ```
   */
  neg(): Expr {
    const value = numericLiterals.get(this);
    if (value !== undefined) {
      return lit(-value);
    }
    return new Expr(this.inner.neg());
  }

  /**
   * Absolute value of a number.
   *
   * @example
   * ```ts
   * import { col } from "@lancedb/lancedb";
   * const large = col("change").abs().gt(5);
   * ```
   */
  abs(): Expr {
    return new Expr(this.inner.abs());
  }

  /** Convert a string to lowercase. */
  lower(): Expr {
    return new Expr(this.inner.lower());
  }

  /** Convert a string to uppercase. */
  upper(): Expr {
    return new Expr(this.inner.upper());
  }

  /** Test whether a string contains a substring. */
  contains(substr: ExprLike): Expr {
    return new Expr(this.inner.contains(coerce(substr).inner));
  }

  /** Test membership in a list of values. */
  isIn(values: ExprLike[]): Expr {
    return new Expr(this.inner.isIn(values.map((v) => coerce(v).inner)));
  }

  /**
   * Test whether this expression is null.
   *
   * @example
   * ```ts
   * import { col } from "@lancedb/lancedb";
   * const expr = col("a").isNull();
   * ```
   */
  isNull(): Expr {
    return new Expr(this.inner.isNull());
  }

  /**
   * Test whether this expression is not null.
   *
   * @example
   * ```ts
   * import { col } from "@lancedb/lancedb";
   * const expr = col("a").isNotNull();
   * ```
   */
  isNotNull(): Expr {
    return new Expr(this.inner.isNotNull());
  }

  /** Cast to an Arrow data type, such as "Int64". */
  cast(dataType: string): Expr {
    return new Expr(this.inner.cast(dataType));
  }

  /** Serialize with the LanceDB SQL dialect, preserving column case. */
  toSql(): string {
    return this.inner.toSql();
  }
}

/** Reference a column by its exact, case-sensitive name. */
export function col(name: string): Expr {
  return new Expr(nativeCol(name));
}

/**
 * Create a string, numeric or date literal. Unsafe integers are represented as
 * Float64. Pass a bigint to keep every digit of a 64-bit integer.
 *
 * A Date is compared as an instant, whatever timezone the column has. A column
 * without a timezone holds UTC, which is how a Date is written to it.
 *
 * For a date column, cast the literal to its type, for example
 * `lit(date).cast("Date32")`. The filter can then use an index on the column,
 * and the column can hold years outside 1677 to 2262.
 *
 * @example
 * ```ts
 * table.query().where(col("createdAt").gte(new Date("2026-01-09")));
 * ```
 */
export function lit(value: string | number | bigint | Date): Expr {
  if (typeof value === "string") {
    return new Expr(nativeLit(value));
  }
  if (isDate(value)) {
    const milliseconds = value.getTime();
    if (Number.isNaN(milliseconds)) {
      throw new RangeError("Cannot use an Invalid Date in an expression");
    }
    // Unlike the ISO text, the number also works for years above 9999.
    return litInt(milliseconds).cast('Timestamp(ms, "UTC")');
  }
  if (typeof value === "bigint") {
    if (Number.isSafeInteger(Number(value))) {
      return litInt(Number(value));
    }
    const dataType = BigInt.asIntN(64, value) === value ? "Int64" : "UInt64";
    if (dataType === "UInt64" && BigInt.asUintN(64, value) !== value) {
      throw new RangeError("bigint literals must fit in a 64-bit integer");
    }
    // Native literals only take JavaScript numbers, so cast the decimal text.
    return lit(value.toString()).cast(dataType);
  }
  const expr = new Expr(
    Number.isSafeInteger(value) ? nativeLitInt(value) : nativeLit(value),
  );
  numericLiterals.set(expr, value);
  return expr;
}

/** Create a boolean literal. */
export function litBool(value: boolean): Expr {
  return new Expr(nativeLitBool(value));
}

/** Create an Int64 literal from a JavaScript safe integer. Other numbers throw RangeError. */
export function litInt(value: number): Expr {
  if (!Number.isSafeInteger(value)) {
    throw new RangeError("Integer literals must be safe integers");
  }
  const expr = new Expr(nativeLitInt(value));
  numericLiterals.set(expr, value);
  return expr;
}

/** Call a registered SQL function, such as `func("lower", col("firstName"))`. */
export function func(name: string, ...args: ExprLike[]): Expr {
  return new Expr(
    nativeFunc(
      name,
      args.map((a) => coerce(a).inner),
    ),
  );
}

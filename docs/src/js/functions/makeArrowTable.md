[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / makeArrowTable

# Function: makeArrowTable()

```ts
function makeArrowTable(
   data,
   options?,
   metadata?): ArrowTable
```

An enhanced version of the apache-arrow makeTable function from Apache Arrow
that supports nested fields and embeddings columns.

(typically you do not need to call this function.  It will be called automatically
when creating a table or adding data to it)

This function converts an array of Record<String, any> (row-major JS objects)
to an Arrow Table (a columnar structure)

If a schema is provided then it will be used to determine the resulting array
types.  Fields will also be reordered to fit the order defined by the schema.

A `Date` is rounded down to the unit of its timestamp column, including dates
before 1970.  For example, a column in seconds drops the milliseconds.
Timestamp ticks must fit in a signed 64-bit integer. If row data passed to
`createTable`, `add`, or `mergeInsert` exceeds that range, conversion throws
a `RangeError`. Choose a coarser timestamp unit in the table schema when you
need a wider date range and can accept less precision.

Fractional numbers represent epoch milliseconds. Arrow converts fractional
ticks in all four timestamp units and may reject them depending on its
version. LanceDB corrects Arrow 15's negative tick wrap within the safe
integer range. For nanoseconds beyond that range, it keeps whole milliseconds
exact and rounds the fraction to the nearest nanosecond, with ties toward the
later timestamp. A microsecond value with absolute magnitude under 2^42
milliseconds (about the years 1830 to 2109) keeps its exact ticks when it
equals `ticks / 1000` or `Math.trunc(ticks / 1000) + (ticks % 1000) / 1000`
in float64, matching Arrow 17 and later `toArray()` output in that range.

A date column takes a `Date` or integer epoch milliseconds (a date64 column
also a `bigint`); a date32 column keeps the UTC day of the value.  Other
values, such as a string or an Invalid Date, are rejected instead of being
stored as 1970-01-01. The same validation applies inside maps, including
checks for values outside the date column's storage range. Convert date
strings to valid `Date` values before passing rows to `createTable`,
`add`, or `mergeInsert`.

Integer, time and duration columns of any width accept both `number` and
`bigint` values, also inside lists, maps and structs.  Float columns accept
`bigint` values too (converted to `number`), except float vector
(fixed-size list) columns.

A decimal column takes a `number`, a `bigint` or a string such as `"1.25"`,
also inside lists, maps and structs.  A `bigint` is a whole number like any
other: `5` and `5n` are both stored as 5.00 in a column with scale 2.  Digits
beyond the scale are rounded, half away from zero.  A value that does not fit
the precision throws a `RangeError`, and `NaN`, `Infinity` or text that is not
a number throws a `TypeError`.  A decimal returned by a query can be passed back
as it is to a column with the same scale and bit width.  Do not turn it into a
string or number first: that gives the integer without the scale, 125 for 1.25.

If a schema is not provided then the types will be inferred and the field order
will be controlled by the order of properties in the first record.  If a type
is inferred it will always be nullable.

If not all fields are found in the data, then a subset of the schema will be
returned.

A value that only some records leave out is null.  Writing it to a column that
is not nullable fails, like an explicit null.  The same applies to a field that a
struct inside a list or map leaves out.

An empty object in a struct column is a struct whose fields are all null, not a
null struct.  If no record sets a field of the struct, a schema is required.

A field that is not part of the provided schema is an error, at any depth.  A
struct or record field whose value is `undefined` is ignored.

A string-keyed map column (`Utf8`, `LargeUtf8`, or `Utf8View` keys) accepts a
plain object (including `{}`) in addition to a `Map`, including inside nested
structs and maps, when a schema declares the map type.  Without a declared map
schema, plain objects are still inferred as `Struct` (and `{}` still requires a
schema or another row that sets a field).  Inside a plain object converted to a
map, an enumerable own property whose value is `undefined` is kept as an entry
with a `null` value rather than ignored like a struct field, matching
`new Map(Object.entries(obj))`; omit the key if you do not want a `null` entry.
In plain-object maps outside lists and explicit `Map`s, mismatched plain-object
values for scalar or non-string-keyed map value types are rejected; pass a value
matching the declared type (or a `Map` for non-string-keyed nested maps)
instead.  Inside lists and explicit `Map`s, a plain object given for a map with
integer, float, time, duration or timestamp keys must have property names that
are numbers of that type, such as `{ 1: "a" }`; any other name throws a
`TypeError`.  When two map keys convert to the same JavaScript value (for example
`1` and `1n` in an `Int64` map, or floats that round to the same `Float16`
value), conversion throws an error instead of dropping an earlier entry.  Other
keys that Arrow stores as equal, and maps holding timestamps or dates, can keep
duplicate keys; pass an Arrow table when you need to preserve duplicate keys.

A list column takes an array or a typed array, also inside lists, maps and
structs.  A string, number, boolean or `bigint` is rejected instead of being
stored as a list of its characters or as an empty list (except in float vector
(fixed-size list) columns).

A boolean column rejects a string, also inside lists, maps and structs,
instead of storing it as `false` (`"true"` included).

Rows returned by a query can be passed back as they are.  The Arrow vectors
and rows that `toArray()` returns for list, struct and map values are read as
arrays, records and `Map`s.  A map with a duplicate key is rejected, because a
`Map` cannot hold it.

If the input is empty then a schema must be provided to create an empty table.

When a schema is not specified then data types will be inferred.  The inference
rules are as follows:

 - boolean => Bool
 - number => Float64
 - bigint => Int64
 - String => Utf8
 - Buffer => Binary
 - Date => Timestamp (millisecond)
 - Record<String, any> => Struct
 - Array<any> => List

## Parameters

* **data**: `Record`&lt;`string`, `unknown`&gt;[]

* **options?**: `Partial`&lt;[`MakeArrowTableOptions`](../classes/MakeArrowTableOptions.md)&gt;

* **metadata?**: `Map`&lt;`string`, `string`&gt;

## Returns

`ArrowTable`

## Example

```ts
import { fromTableToBuffer, makeArrowTable } from "../arrow";
import { Field, FixedSizeList, Float16, Float32, Int32, Schema } from "apache-arrow";

const schema = new Schema([
  new Field("a", new Int32()),
  new Field("b", new Float32()),
  new Field("c", new FixedSizeList(3, new Field("item", new Float16()))),
 ]);
 const table = makeArrowTable([
   { a: 1, b: 2, c: [1, 2, 3] },
   { a: 4, b: 5, c: [4, 5, 6] },
   { a: 7, b: 8, c: [7, 8, 9] },
 ], { schema });
```

By default it assumes that the column named `vector` is a vector column
and it will be converted into a fixed size list array of type float32.
The `vectorColumns` option can be used to support other vector column
names and data types.

```ts
const schema = new Schema([
  new Field("a", new Float64()),
  new Field("b", new Float64()),
  new Field(
    "vector",
    new FixedSizeList(3, new Field("item", new Float32()))
  ),
]);
const table = makeArrowTable([
  { a: 1, b: 2, vector: [1, 2, 3] },
  { a: 4, b: 5, vector: [4, 5, 6] },
  { a: 7, b: 8, vector: [7, 8, 9] },
]);
assert.deepEqual(table.schema, schema);
```

You can specify the vector column types and names using the options as well

```ts
const schema = new Schema([
  new Field('a', new Float64()),
  new Field('b', new Float64()),
  new Field('vec1', new FixedSizeList(3, new Field('item', new Float16()))),
  new Field('vec2', new FixedSizeList(3, new Field('item', new Float16())))
]);
const table = makeArrowTable([
  { a: 1, b: 2, vec1: [1, 2, 3], vec2: [2, 4, 6] },
  { a: 4, b: 5, vec1: [4, 5, 6], vec2: [8, 10, 12] },
  { a: 7, b: 8, vec1: [7, 8, 9], vec2: [14, 16, 18] }
], {
  vectorColumns: {
    vec1: { type: new Float16() },
    vec2: { type: new Float16() }
  }
}
assert.deepEqual(table.schema, schema)
```

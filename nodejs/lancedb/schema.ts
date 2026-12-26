// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  isAnyArrayBuffer,
  isDataView,
  isDate,
  isMap,
  isRegExp,
  isSet,
} from "node:util/types";
import {
  Binary,
  Bool,
  DataType,
  Dictionary,
  Field,
  FixedSizeList,
  Float32,
  Float64,
  Int32,
  Int64,
  List,
  Schema,
  Struct,
  TimestampMillisecond,
  Utf8,
  util as arrowUtil,
} from "apache-arrow";
import { isBytesType, isLargeList, typedArrayToArrowType } from "./arrow_type";
import { isBlobField } from "./blob";
import { sanitizeType } from "./sanitize";

type InferenceOptions = {
  dictionaryEncodeStrings: boolean;
  vectorColumns: Record<string, { type: unknown }>;
};

/**
 * Infer the Arrow schema represented by a set of records.
 *
 * This is the intentionally small interface to schema inference. The stateful
 * details of combining partial type evidence are encapsulated below so callers
 * only need to provide records, an optional schema, and inference options.
 */
export function inferSchema(
  data: Array<Record<string, unknown>>,
  schema: Schema | undefined,
  options: InferenceOptions,
): Schema {
  return new SchemaInferrer(schema, options).infer(data);
}

class SchemaInferrer {
  private readonly fields = new FieldTree();
  private readonly structCollections: StructCollection[];

  constructor(
    private readonly providedSchema: Schema | undefined,
    private readonly options: InferenceOptions,
  ) {
    this.structCollections = findStructCollections(
      providedSchema?.fields ?? [],
    );
  }

  infer(data: Array<Record<string, unknown>>): Schema {
    for (const [row, record] of data.entries()) {
      for (const [path, value] of recordPathsAndValues(
        record,
        [],
        this.providedSchema,
        row,
      )) {
        this.observe(path, value, row);
      }
      for (const { path, type, label } of this.structCollections) {
        assertKnownFields(valueAtPath(record, path), type, label, row);
      }
    }

    return this.providedSchema === undefined
      ? new Schema(fieldsFromTree(this.fields))
      : new Schema(matchingFields(this.providedSchema.fields, this.fields));
  }

  private observe(path: string[], value: unknown, row: number): void {
    const schema = this.providedSchema;
    assertSupportedValue(
      value,
      path.join("."),
      row,
      schema && (() => fieldAtPath(schema, path)?.type),
    );

    const current = this.fields.get(path);
    if (current === undefined) {
      this.addField(path, value, row);
    } else if (this.providedSchema === undefined) {
      this.updateInferredField(path, value, row, current);
    } else if (current instanceof DeferredTypeEvidence) {
      if (value != null) {
        this.addSchemaField(this.providedSchema, path, value, row);
      }
    } else if (current instanceof FieldTree || DataType.isStruct(current)) {
      assertStructValue(path, value, row);
    }
  }

  private addField(path: string[], value: unknown, row: number): void {
    if (this.providedSchema !== undefined) {
      this.addSchemaField(this.providedSchema, path, value, row);
      return;
    }

    const evidence =
      this.inferType(value, path) ?? DeferredTypeEvidence.from(value, row);
    if (evidence === undefined) {
      throw typeInferenceError(path, row);
    }

    const conflict = this.fields.set(
      path,
      evidence,
      (existing) =>
        existing instanceof DeferredTypeEvidence && existing.canBecomeStruct(),
    );
    if (conflict !== undefined) {
      throw branchConflictError(conflict, row, "Struct");
    }
  }

  private addSchemaField(
    schema: Schema,
    path: string[],
    value: unknown,
    row: number,
  ): void {
    const field = fieldAtPath(schema, path);
    if (field === undefined) {
      throw new Error(
        `Found field not in schema: ${path.join(".")} at row ${row}`,
      );
    }
    if (DataType.isStruct(field.type)) {
      assertStructValue(path, value, row);
    }

    // Nulls and empty records are kept as deferred evidence so that a struct
    // field seen first as one of them can be replaced by a record in a later
    // row, just as a record seen first already ignores them in later rows.
    // An empty Map given for a struct counts as an empty record.
    const evidence =
      isPlainMap(value) &&
      value.size === 0 &&
      DataType.isStruct(field.type) &&
      !isBlobField(field)
        ? {}
        : value;
    const conflict = this.fields.set(
      path,
      DeferredTypeEvidence.from(evidence, row) ?? field.type,
      (existing) =>
        existing instanceof DeferredTypeEvidence && existing.canBecomeStruct(),
    );
    if (conflict !== undefined) {
      throw branchConflictError(conflict, row, "Struct");
    }
  }

  private updateInferredField(
    path: string[],
    value: unknown,
    row: number,
    current: FieldNode,
  ): void {
    const newType = this.inferType(value, path);
    const deferred = DeferredTypeEvidence.from(value, row);

    if (current instanceof FieldTree) {
      if (deferred?.canBecomeStruct()) {
        return;
      }
      throw schemaInferenceError(
        path,
        row,
        "Struct",
        describeEvidence(newType ?? deferred),
      );
    }

    if (current instanceof DeferredTypeEvidence) {
      this.resolveDeferredField(path, row, current, newType, deferred);
      return;
    }

    if (newType !== undefined) {
      if (!inferredTypesEqual(current, newType)) {
        throw schemaInferenceError(
          path,
          row,
          describeEvidence(current),
          describeEvidence(newType),
        );
      }
      return;
    }

    if (deferred === undefined || !deferred.matches(current)) {
      throw schemaInferenceError(
        path,
        row,
        describeEvidence(current),
        describeEvidence(deferred),
      );
    }
  }

  private resolveDeferredField(
    path: string[],
    row: number,
    current: DeferredTypeEvidence,
    newType: DataType | undefined,
    deferred: DeferredTypeEvidence | undefined,
  ): void {
    if (newType !== undefined) {
      if (!current.matches(newType)) {
        throw schemaInferenceError(
          path,
          row,
          current.describe(),
          describeEvidence(newType),
        );
      }
      this.fields.set(path, newType);
      return;
    }

    if (deferred !== undefined) {
      this.fields.set(path, current.merge(deferred));
      return;
    }

    throw schemaInferenceError(
      path,
      row,
      current.describe(),
      describeEvidence(newType),
    );
  }

  private inferType(value: unknown, path: string[]): DataType | undefined {
    if (typeof value === "bigint") {
      return new Int64();
    }
    if (typeof value === "number") {
      return new Float64();
    }
    if (typeof value === "string") {
      return this.options.dictionaryEncodeStrings
        ? new Dictionary(new Utf8(), new Int32())
        : new Utf8();
    }
    if (typeof value === "boolean") {
      return new Bool();
    }
    if (isDate(value)) {
      return new TimestampMillisecond();
    }
    if (value instanceof Buffer) {
      return new Binary();
    }
    if (ArrayBuffer.isView(value) && !isDataView(value)) {
      const typedArray = typedArrayToArrowType(value);
      return typedArray === undefined
        ? undefined
        : new FixedSizeList(
            typedArray.length,
            new Field("item", typedArray.elementType, true),
          );
    }
    if (!Array.isArray(value) || value.length === 0) {
      return undefined;
    }

    const configuredVector =
      path.length === 1 && Object.hasOwn(this.options.vectorColumns, path[0])
        ? this.options.vectorColumns[path[0]]
        : undefined;
    const itemType = this.inferArrayItemType(value, path);
    if (
      configuredVector !== undefined &&
      (itemType === undefined
        ? value.every((item) => item == null)
        : DataType.isFloat(itemType))
    ) {
      return new FixedSizeList(
        value.length,
        new Field("item", sanitizeType(configuredVector.type), true),
      );
    }

    if (itemType === undefined) {
      return undefined;
    }

    // Only 1D lists of floats infer as fixed-size vectors; non-float lists
    // (strings, booleans, dates, nested multivectors) stay List<itemType>.
    return nameSuggestsVectorColumn(path[path.length - 1]) &&
      DataType.isFloat(itemType)
      ? new FixedSizeList(value.length, new Field("item", new Float32(), true))
      : new List(new Field("item", itemType, true));
  }

  private inferArrayItemType(
    values: unknown[],
    path: string[],
  ): DataType | undefined {
    let itemType: DataType | undefined;
    let primitiveKind: PrimitiveKind | undefined;
    const deferredItems: unknown[] = [];

    for (const value of values) {
      const kind = typeof value;
      if (primitiveKind !== undefined && kind === primitiveKind) {
        continue;
      }
      const candidate = this.inferType(value, path);
      if (candidate === undefined) {
        if (!isDeferredValue(value)) {
          return undefined;
        }
        deferredItems.push(value);
      } else if (itemType === undefined) {
        itemType = candidate;
        primitiveKind = isShortcutKind(
          kind,
          this.options.dictionaryEncodeStrings,
        )
          ? kind
          : undefined;
      } else if (!inferredTypesEqual(itemType, candidate)) {
        return undefined;
      }
    }

    if (itemType === undefined) {
      return undefined;
    }
    return deferredItems.every((value) =>
      deferredValueMatchesType(value, itemType),
    )
      ? itemType
      : undefined;
  }
}

type PrimitiveKind = "number" | "bigint" | "string" | "boolean";

// Strings are excluded when dictionaryEncodeStrings is set: each inferType call
// then constructs a Dictionary, which advances Arrow's module-wide dictionary-ID
// counter, and those IDs are written into IPC. Skipping the calls would shift
// every later dictionary ID.
function isShortcutKind(
  kind: string,
  dictionaryEncodeStrings: boolean,
): kind is PrimitiveKind {
  return (
    kind === "number" ||
    kind === "bigint" ||
    kind === "boolean" ||
    (kind === "string" && !dictionaryEncodeStrings)
  );
}

/**
 * Nulls, empty records and empty/all-null lists that do not determine a type by
 * themselves.
 */
class DeferredTypeEvidence {
  private constructor(
    private readonly row: number,
    private readonly values: unknown[],
  ) {}

  static from(value: unknown, row: number): DeferredTypeEvidence | undefined {
    if (!isDeferredValue(value)) {
      return undefined;
    }
    return new DeferredTypeEvidence(row, value == null ? [] : [value]);
  }

  /** True if only nulls and empty records were seen. */
  canBecomeStruct(): boolean {
    return this.values.every(isEmptyRecord);
  }

  matches(type: DataType): boolean {
    return this.values.every((value) => deferredValueMatchesType(value, type));
  }

  /** Appends `other` into this evidence; each instance is owned by one FieldTree slot. */
  merge(other: DeferredTypeEvidence): DeferredTypeEvidence {
    for (const value of other.values) {
      this.values.push(value);
    }
    return this;
  }

  describe(): string {
    const value = this.values[0];
    if (value === undefined) {
      return "null";
    }
    return Array.isArray(value) ? `List[${value.length}]` : "Struct";
  }

  firstRow(): number {
    return this.row;
  }
}

type FieldNode = DataType | DeferredTypeEvidence | FieldTree;
type LeafNode = Exclude<FieldNode, FieldTree>;
type FieldConflict = { path: string[]; value: FieldNode };

/** Nested field state, kept separate from Arrow's eventual Struct types. */
class FieldTree {
  private readonly children = new Map<string, FieldNode>();

  get(path: string[]): FieldNode | undefined {
    let current: FieldNode = this;
    for (const part of path) {
      if (!(current instanceof FieldTree)) {
        return undefined;
      }
      const child = current.children.get(part);
      if (child === undefined) {
        return undefined;
      }
      current = child;
    }
    return current;
  }

  set(
    path: string[],
    value: LeafNode,
    canReplaceLeaf: (value: LeafNode) => boolean = () => false,
  ): FieldConflict | undefined {
    let branch: FieldTree = this;
    for (const [index, part] of path.slice(0, -1).entries()) {
      const child = branch.children.get(part);
      if (child === undefined || (isLeaf(child) && canReplaceLeaf(child))) {
        const nextBranch = new FieldTree();
        branch.children.set(part, nextBranch);
        branch = nextBranch;
      } else if (child instanceof FieldTree) {
        branch = child;
      } else {
        return { path: path.slice(0, index + 1), value: child };
      }
    }

    const name = path[path.length - 1];
    const current = branch.children.get(name);
    if (current instanceof FieldTree) {
      return { path, value: current };
    }
    branch.children.set(name, value);
    return undefined;
  }

  entries(): IterableIterator<[string, FieldNode]> {
    return this.children.entries();
  }

  has(name: string): boolean {
    return this.children.has(name);
  }
}

function isLeaf(value: FieldNode): value is LeafNode {
  return !(value instanceof FieldTree);
}

function fieldsFromTree(tree: FieldTree, path: string[] = []): Field[] {
  const fields: Field[] = [];
  for (const [name, value] of tree.entries()) {
    if (value instanceof FieldTree) {
      fields.push(
        new Field(
          name,
          new Struct(fieldsFromTree(value, [...path, name])),
          true,
        ),
      );
    } else if (value instanceof DeferredTypeEvidence) {
      throw typeInferenceError([...path, name], value.firstRow());
    } else {
      fields.push(new Field(name, value, true));
    }
  }
  return fields;
}

function matchingFields(fields: Field[], tree: FieldTree): Field[] {
  const matches: Field[] = [];
  for (const field of fields) {
    if (!tree.has(field.name)) {
      continue;
    }
    const value = tree.get([field.name]);
    if (value instanceof FieldTree) {
      const struct = field.type as Struct;
      matches.push(
        new Field(
          field.name,
          new Struct(matchingFields(struct.children, value)),
          field.nullable,
          field.metadata,
        ),
      );
    } else {
      matches.push(field);
    }
  }
  return matches;
}

function isPlainMap(value: unknown): value is Map<unknown, unknown> {
  if (!isMap(value)) {
    return false;
  }
  if (value instanceof Map) {
    return value.constructor === Map;
  }
  const proto = Object.getPrototypeOf(value);
  const rootProto = proto === null ? null : Object.getPrototypeOf(proto);
  return rootProto !== null && Object.getPrototypeOf(rootProto) === null;
}

function isStructAtPath(schema: Schema | undefined, path: string[]): boolean {
  if (schema === undefined) {
    return false;
  }
  const field = fieldAtPath(schema, path);
  return (
    field !== undefined && DataType.isStruct(field.type) && !isBlobField(field)
  );
}

function* recordPathsAndValues(
  record: Record<string, unknown> | Map<unknown, unknown>,
  path: string[] = [],
  schema?: Schema,
  row = 0,
): Generator<[string[], unknown]> {
  const entries: Iterable<[unknown, unknown]> = isPlainMap(record)
    ? record.entries()
    : Object.entries(record);
  for (const [rawName, value] of entries) {
    if (value === undefined) {
      continue;
    }
    if (typeof rawName !== "string") {
      throw new Error(
        `Found field not in schema: ${[...path, String(rawName)].join(".")} at row ${row}`,
      );
    }
    const nextPath = [...path, rawName];
    if (
      isRecord(value) ||
      (isPlainMap(value) && value.size > 0 && isStructAtPath(schema, nextPath))
    ) {
      yield* recordPathsAndValues(value, nextPath, schema, row);
    } else {
      yield [nextPath, value];
    }
  }
}

function isPlainObjectPrototype(prototype: unknown): boolean {
  return (
    prototype === Object.prototype ||
    prototype === null ||
    Object.getPrototypeOf(prototype) === null
  );
}

/** Whether a value is a plain object, with or without fields. */
function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return (
    isPlainObjectPrototype(prototype) &&
    (prototype === Object.prototype ||
      prototype === null ||
      Object.prototype.toString.call(value) === "[object Object]")
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return isPlainRecord(value) && Object.keys(value).length > 0;
}

/** Whether a value is `{}`, a struct that sets none of its fields. */
function isEmptyRecord(value: unknown): boolean {
  return isPlainRecord(value) && Object.keys(value).length === 0;
}

function isUnsupportedObject(value: unknown): boolean {
  if (
    typeof value !== "object" ||
    value === null ||
    Array.isArray(value) ||
    isRecord(value)
  ) {
    return false;
  }
  // Preserve the object types already passed through to Arrow. Other objects
  // must not disappear while walking struct fields.
  return !(
    isRegExp(value) ||
    isDate(value) ||
    isSet(value) ||
    isMap(value) ||
    Buffer.isBuffer(value) ||
    ArrayBuffer.isView(value)
  );
}

/**
 * Primitives and null only. Functions (including revoked callable proxies,
 * whose `typeof` is `"function"`) keep the recursive check so `Array.isArray`
 * still throws for revoked proxies.
 */
const isPrimitive = (value: unknown): boolean =>
  value === null || (typeof value !== "object" && typeof value !== "function");

/**
 * Rejects objects that cannot be converted.  With a schema, `typeOf` looks up
 * the type of the field, which `{}` and an ArrayBuffer need: they are only
 * values for a struct and for a binary column.
 */
function assertSupportedValue(
  value: unknown,
  field: string,
  row: number,
  typeOf?: () => DataType | undefined,
): void {
  if (Array.isArray(value)) {
    for (const [index, item] of value.entries()) {
      if (typeof index === "number" && isPrimitive(item)) {
        continue;
      }
      assertSupportedValue(
        item,
        `${field}[${index}]`,
        row,
        typeOf && (() => listItemType(typeOf())),
      );
    }
  } else if (isRecord(value)) {
    for (const [name, child] of Object.entries(value)) {
      if (isPrimitive(child)) {
        continue;
      }
      assertSupportedValue(
        child,
        `${field}.${name}`,
        row,
        typeOf && (() => structFieldType(typeOf(), name)),
      );
    }
  } else if (
    isEmptyRecord(value)
      ? typeOf !== undefined && !DataType.isStruct(typeOf())
      : isUnsupportedObject(value) &&
        !(isAnyArrayBuffer(value) && takesBytes(typeOf?.()))
  ) {
    throw new Error(
      `Unsupported object value for field ${field} at row ${row}.`,
    );
  }
}

/** Whether a column of this type stores bytes, as they are or in a dictionary. */
function takesBytes(type: DataType | undefined): boolean {
  return (
    type !== undefined &&
    isBytesType(DataType.isDictionary(type) ? type.dictionary : type)
  );
}

function listItemType(type: DataType | undefined): DataType | undefined {
  return type !== undefined && !DataType.isMap(type)
    ? collectionFields(type)[0]?.type
    : undefined;
}

function structFieldType(
  type: DataType | undefined,
  name: string,
): DataType | undefined {
  return DataType.isStruct(type)
    ? type.children.find((child) => child.name === name)?.type
    : undefined;
}

/**
 * Rejects primitives, arrays, and typed arrays given for a struct field, which
 * would otherwise be written as a struct with every child null.
 */
function assertStructValue(path: string[], value: unknown, row: number): void {
  if (
    value == null ||
    (typeof value === "object" &&
      !Array.isArray(value) &&
      !ArrayBuffer.isView(value))
  ) {
    return;
  }
  const kind =
    typeof value === "object" ? value.constructor.name : typeof value;
  throw new Error(
    `Expected a struct value for field ${path.join(".")} at row ${row}, got ${kind}.`,
  );
}

function fieldAtPath(schema: Schema, path: string[]): Field | undefined {
  let fields = schema.fields;
  let field: Field | undefined;
  for (const [index, name] of path.entries()) {
    field = fields.find((candidate) => candidate.name === name);
    if (field === undefined || index === path.length - 1) {
      return field;
    }
    if (!DataType.isStruct(field.type)) {
      return undefined;
    }
    fields = field.type.children;
  }
  return field;
}

/** A list or map column, possibly inside a struct, that contains structs. */
type StructCollection = {
  path: string[];
  type: DataType;
  label: string;
};

/** The item field of a list, or the key and value fields of a map. */
function collectionFields(type: DataType): Field[] {
  if (DataType.isList(type) || DataType.isFixedSizeList(type)) {
    return type.children;
  }
  if (isLargeList(type)) {
    return (type as unknown as List).children;
  }
  if (DataType.isMap(type)) {
    return type.children[0].type.children;
  }
  return [];
}

function containsStruct(field: Field): boolean {
  if (DataType.isStruct(field.type)) {
    return !isBlobField(field);
  }
  return collectionFields(field.type).some(containsStruct);
}

function findStructCollections(
  fields: Field[],
  parent: string[] = [],
): StructCollection[] {
  return fields.flatMap((field) => {
    const path = [...parent, field.name];
    if (DataType.isStruct(field.type)) {
      return isBlobField(field)
        ? []
        : findStructCollections(field.type.children, path);
    }
    return containsStruct(field)
      ? [{ path, type: field.type, label: path.join(".") }]
      : [];
  });
}

function valueAtPath(record: Record<string, unknown>, path: string[]): unknown {
  let value: unknown = record;
  for (const name of path) {
    if (isPlainMap(value)) {
      value = value.get(name);
    } else if (isRecord(value)) {
      value = value[name];
    } else {
      return undefined;
    }
  }
  return value;
}

/**
 * Rejects fields of structs inside lists and maps that the schema does not
 * have.  Arrow's builders only read the fields they know, so the values would
 * be dropped silently.
 */
function assertKnownFields(
  value: unknown,
  type: DataType,
  label: string,
  row: number,
): void {
  if (DataType.isStruct(type)) {
    if (
      typeof value !== "object" ||
      value === null ||
      ArrayBuffer.isView(value)
    ) {
      return;
    }
    if (Array.isArray(value)) {
      for (const [index, field] of type.children.entries()) {
        if (index < value.length && !isBlobField(field)) {
          assertKnownFields(
            value[index],
            field.type,
            `${label}.${field.name}`,
            row,
          );
        }
      }
      return;
    }
    // Arrow also accepts a plain Map from field name to value as a struct.
    const entries = isPlainMap(value) ? value : Object.entries(value);
    for (const [name, child] of entries) {
      if (child === undefined) {
        continue;
      }
      const field = type.children.find((candidate) => candidate.name === name);
      if (field === undefined) {
        throw new Error(
          `Found field not in schema: ${label}.${String(name)} at row ${row}`,
        );
      }
      if (!isBlobField(field)) {
        assertKnownFields(child, field.type, `${label}.${name}`, row);
      }
    }
    return;
  }

  const fields = collectionFields(type);
  if (!fields.some(containsStruct)) {
    return;
  }
  if (DataType.isMap(type)) {
    let entries: [unknown, unknown][] = [];
    if (isMap(value)) {
      entries = [...value];
    } else if (isRecord(value)) {
      entries = Object.entries(value);
    }
    for (const [index, [key, item]] of entries.entries()) {
      // An object as key has no readable form, so its position is named.
      const name = typeof key === "object" ? index : String(key);
      assertKnownFields(key, fields[0].type, `${label}[${name}]`, row);
      assertKnownFields(item, fields[1].type, `${label}[${name}]`, row);
    }
  } else if (Array.isArray(value)) {
    for (const [index, item] of value.entries()) {
      assertKnownFields(item, fields[0].type, `${label}[${index}]`, row);
    }
  }
}

function isDeferredValue(value: unknown): boolean {
  return (
    value == null ||
    (Array.isArray(value) && value.every(isDeferredValue)) ||
    isEmptyRecord(value)
  );
}

function deferredValueMatchesType(value: unknown, type: DataType): boolean {
  if (value == null) {
    return true;
  }
  if (!Array.isArray(value)) {
    return isEmptyRecord(value) && DataType.isStruct(type);
  }
  if (DataType.isList(type)) {
    return value.every((item) =>
      deferredValueMatchesType(item, type.valueType),
    );
  }
  if (DataType.isFixedSizeList(type)) {
    return (
      value.length === type.listSize &&
      value.every((item) => deferredValueMatchesType(item, type.valueType))
    );
  }
  return false;
}

function inferredTypesEqual(current: DataType, candidate: DataType): boolean {
  if (DataType.isDictionary(current)) {
    return (
      DataType.isDictionary(candidate) &&
      current.isOrdered === candidate.isOrdered &&
      inferredTypesEqual(current.indices, candidate.indices) &&
      inferredTypesEqual(current.dictionary, candidate.dictionary)
    );
  }
  if (DataType.isList(current)) {
    return (
      DataType.isList(candidate) &&
      current.valueField.name === candidate.valueField.name &&
      current.valueField.nullable === candidate.valueField.nullable &&
      inferredTypesEqual(current.valueType, candidate.valueType)
    );
  }
  if (DataType.isFixedSizeList(current)) {
    return (
      DataType.isFixedSizeList(candidate) &&
      current.listSize === candidate.listSize &&
      current.valueField.name === candidate.valueField.name &&
      current.valueField.nullable === candidate.valueField.nullable &&
      inferredTypesEqual(current.valueType, candidate.valueType)
    );
  }
  return arrowUtil.compareTypes(current, candidate);
}

function describeEvidence(
  evidence: DataType | DeferredTypeEvidence | undefined,
): string {
  if (evidence === undefined) {
    return "an unsupported value";
  }
  return evidence instanceof DeferredTypeEvidence
    ? evidence.describe()
    : evidence.toString();
}

function branchConflictError(
  conflict: FieldConflict,
  row: number,
  candidate: string,
): Error {
  return schemaInferenceError(
    conflict.path,
    row,
    conflict.value instanceof FieldTree
      ? "Struct"
      : describeEvidence(conflict.value),
    candidate,
  );
}

function schemaInferenceError(
  path: string[],
  row: number,
  currentType: string,
  newType: string,
): Error {
  return new Error(
    `Failed to infer schema for data. Previously inferred type ${currentType} ` +
      `but found ${newType} for field ${path.join(".")} at row ${row}. ` +
      "Consider providing an explicit schema.",
  );
}

function typeInferenceError(path: string[], row: number): Error {
  return new Error(
    `Failed to infer data type for field ${path.join(".")} at row ${row}. ` +
      "Consider providing an explicit schema.",
  );
}

function nameSuggestsVectorColumn(name: string): boolean {
  const normalized = name.toLowerCase();
  return normalized.includes("vector") || normalized.includes("embedding");
}

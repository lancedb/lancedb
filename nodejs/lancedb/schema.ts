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
  type Map_,
  Schema,
  Struct,
  TimestampMillisecond,
  Utf8,
  util as arrowUtil,
} from "apache-arrow";
import {
  isBytesType,
  isLargeList,
  isStringType,
  typedArrayToArrowType,
} from "./arrow_type";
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
type PlainMapConversion = {
  convertedMaps: WeakSet<Map<unknown, unknown>>;
  convert?: (
    value: unknown,
    type: DataType,
  ) => Map<unknown, unknown> | undefined;
  rows: Map<number, Record<string, unknown>>;
};

export function inferSchema(
  data: Array<Record<string, unknown>>,
  schema: Schema | undefined,
  options: InferenceOptions,
  plainMaps?: PlainMapConversion,
): Schema {
  return new SchemaInferrer(schema, options, plainMaps).infer(data);
}

class SchemaInferrer {
  private readonly fields = new FieldTree();
  private readonly structCollections: StructCollection[];

  constructor(
    private readonly providedSchema: Schema | undefined,
    private readonly options: InferenceOptions,
    private readonly plainMaps?: PlainMapConversion,
  ) {
    this.structCollections = findStructCollections(
      providedSchema?.fields ?? [],
    );
  }

  infer(data: Array<Record<string, unknown>>): Schema {
    for (const [row, record] of data.entries()) {
      let effectiveRecord = record;
      if (
        this.providedSchema !== undefined &&
        this.plainMaps?.convert !== undefined &&
        isPlainMap(record)
      ) {
        effectiveRecord = this.observeContainer(
          record,
          [],
          this.providedSchema,
          this.plainMaps.convert,
          row,
        ) as Record<string, unknown>;
        if (effectiveRecord !== record) {
          this.plainMaps.rows.set(row, effectiveRecord);
        }
      } else {
        this.observeRecord(record, [], row);
      }
      for (const { path, type, label } of this.structCollections) {
        assertKnownFields(valueAtPath(effectiveRecord, path), type, label, row);
      }
    }

    return this.providedSchema === undefined
      ? new Schema(fieldsFromTree(this.fields))
      : new Schema(matchingFields(this.providedSchema.fields, this.fields));
  }

  private observeRecord(
    record: Record<string, unknown>,
    parent: string[],
    row: number,
  ): void {
    for (const [path, value] of recordPathsAndValues(
      record,
      parent,
      this.providedSchema,
      row,
    )) {
      this.observe(path, value, row);
    }
  }

  /** Observe one item of the list at `path` as if it were the value there. */
  observeItem(path: string[], item: unknown, row: number): void {
    if (isRecord(item)) {
      // Counts as an object even if all its fields are undefined.
      this.observe(path, {}, row);
      this.observeRecord(item, path, row);
    } else {
      this.observe(path, item ?? null, row);
    }
  }

  /** The type inferred for the field at `path`. */
  typeAt(path: string[]): DataType {
    return typeFromNode(this.fields.get(path)!, path);
  }

  private observeContainer(
    container: Record<string, unknown> | Map<unknown, unknown>,
    path: string[],
    schema: Schema,
    convert: (
      value: unknown,
      type: DataType,
    ) => Map<unknown, unknown> | undefined,
    row: number,
  ): Record<string, unknown> | Map<unknown, unknown> {
    if (isPlainMap(container)) {
      let changed = false;
      const resolved: [unknown, unknown][] = [];
      for (const [rawName, value] of Map.prototype.entries.call(container)) {
        if (value === undefined) {
          resolved.push([rawName, undefined]);
          continue;
        }
        if (typeof rawName !== "string") {
          throw new Error(
            `Found field not in schema: ${[...path, String(rawName)].join(".")} at row ${row}`,
          );
        }
        const nextPath = [...path, rawName];
        let nextValue = value;
        const fieldType = fieldAtPath(schema, nextPath)?.type;
        if (isStringKeyedMap(fieldType)) {
          const converted = convert(value, fieldType);
          if (converted !== undefined) {
            nextValue = converted;
            changed = true;
          }
          this.observe(nextPath, nextValue, row);
        } else if (
          typeof value === "object" &&
          value !== null &&
          (isRecord(value) ||
            (isPlainMap(value) &&
              value.size > 0 &&
              isStructAtPath(schema, nextPath)))
        ) {
          nextValue = this.observeContainer(
            value,
            nextPath,
            schema,
            convert,
            row,
          );
          if (nextValue !== value) {
            changed = true;
          }
        } else {
          this.observe(nextPath, value, row);
        }
        resolved.push([rawName, nextValue]);
      }
      return changed ? new Map(resolved) : container;
    }

    let changed = false;
    const resolved: [string, unknown][] = [];
    for (const [rawName, value] of Object.entries(container)) {
      if (value === undefined) {
        resolved.push([rawName, undefined]);
        continue;
      }
      const nextPath = [...path, rawName];
      let nextValue = value;
      const fieldType = fieldAtPath(schema, nextPath)?.type;
      if (isStringKeyedMap(fieldType)) {
        const converted = convert(value, fieldType);
        if (converted !== undefined) {
          nextValue = converted;
          changed = true;
        }
        this.observe(nextPath, nextValue, row);
      } else if (
        typeof value === "object" &&
        value !== null &&
        (isRecord(value) ||
          (isPlainMap(value) &&
            value.size > 0 &&
            isStructAtPath(schema, nextPath)))
      ) {
        nextValue = this.observeContainer(
          value,
          nextPath,
          schema,
          convert,
          row,
        );
        if (nextValue !== value) {
          changed = true;
        }
      } else {
        this.observe(nextPath, value, row);
      }
      resolved.push([rawName, nextValue]);
    }
    return changed ? createRecordSnapshot(container, resolved) : container;
  }

  private observe(path: string[], value: unknown, row: number): void {
    const schema = this.providedSchema;
    assertSupportedValue(
      value,
      path.join("."),
      row,
      schema && (() => fieldAtPath(schema, path)?.type),
      undefined,
      this.plainMaps?.convertedMaps,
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
      this.inferType(value, path) ??
      DeferredTypeEvidence.from(value, row) ??
      this.inferRecordList(value, path, row);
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
    const leaf =
      isEmptyRecord(value) && isStringKeyedMap(field.type)
        ? field.type
        : (DeferredTypeEvidence.from(evidence, row) ?? field.type);
    const conflict = this.fields.set(
      path,
      leaf,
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
    if (
      current instanceof RecordListEvidence &&
      (value === null || Array.isArray(value))
    ) {
      current.add(value, row);
      return;
    }

    const newType = this.inferType(value, path);
    const deferred = DeferredTypeEvidence.from(value, row);
    const recordList =
      newType === undefined && deferred === undefined
        ? this.inferRecordList(value, path, row)
        : undefined;

    if (current instanceof FieldTree) {
      if (deferred?.canBecomeStruct()) {
        return;
      }
      throw schemaInferenceError(
        path,
        row,
        "Struct",
        describeEvidence(newType ?? deferred ?? recordList),
      );
    }

    if (current instanceof DeferredTypeEvidence) {
      this.resolveDeferredField(
        path,
        row,
        current,
        newType,
        deferred,
        recordList,
      );
      return;
    }

    if (current instanceof RecordListEvidence) {
      throw schemaInferenceError(
        path,
        row,
        describeEvidence(current),
        describeEvidence(newType ?? deferred),
      );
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
        describeEvidence(deferred ?? recordList),
      );
    }
  }

  private resolveDeferredField(
    path: string[],
    row: number,
    current: DeferredTypeEvidence,
    newType: DataType | undefined,
    deferred: DeferredTypeEvidence | undefined,
    recordList: RecordListEvidence | undefined,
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

    if (recordList !== undefined && current.addTo(recordList)) {
      this.fields.set(path, recordList);
      return;
    }

    throw schemaInferenceError(
      path,
      row,
      current.describe(),
      describeEvidence(recordList),
    );
  }

  /** Evidence for a list that holds objects, at any depth. */
  private inferRecordList(
    value: unknown,
    path: string[],
    row: number,
  ): RecordListEvidence | undefined {
    if (!holdsRecord(value)) {
      return undefined;
    }
    const evidence = new RecordListEvidence(
      path,
      new SchemaInferrer(undefined, this.options),
    );
    evidence.add(value, row);
    return evidence;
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

  /** Adds the values to `list`, or returns false if one of them is no list. */
  addTo(list: RecordListEvidence): boolean {
    for (const value of this.values) {
      if (!Array.isArray(value)) {
        return false;
      }
      list.add(value, this.row);
    }
    return true;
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

/**
 * A list of objects. The items can set different fields, so their type is
 * inferred from the items of all rows together, as for the rows themselves.
 */
class RecordListEvidence {
  constructor(
    private readonly path: string[],
    private readonly items: SchemaInferrer,
  ) {}

  add(value: unknown[] | null, row: number): void {
    for (const item of value ?? []) {
      this.items.observeItem(this.path, item, row);
    }
  }

  toType(): DataType {
    return new List(new Field("item", this.items.typeAt(this.path), true));
  }
}

type FieldNode =
  | DataType
  | DeferredTypeEvidence
  | RecordListEvidence
  | FieldTree;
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
    fields.push(new Field(name, typeFromNode(value, [...path, name]), true));
  }
  return fields;
}

function typeFromNode(node: FieldNode, path: string[]): DataType {
  if (node instanceof FieldTree) {
    return new Struct(fieldsFromTree(node, path));
  }
  if (node instanceof DeferredTypeEvidence) {
    throw typeInferenceError(path, node.firstRow());
  }
  return node instanceof RecordListEvidence ? node.toType() : node;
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

export function unwrapDictionary(
  type: DataType | undefined,
): DataType | undefined {
  let current = type;
  while (current !== undefined && DataType.isDictionary(current)) {
    current = current.dictionary;
  }
  return current;
}

/** Whether a map's keys are strings, directly or in a dictionary. */
export function isStringKeyedMap(type: DataType | undefined): type is Map_ {
  if (!DataType.isMap(type)) {
    return false;
  }
  const keyType = unwrapDictionary(type.children[0].type.children[0]?.type);
  return keyType !== undefined && isStringType(keyType);
}

function isStringKeyedMapAtPath(
  schema: Schema | undefined,
  path: string[],
): boolean {
  return (
    schema !== undefined && isStringKeyedMap(fieldAtPath(schema, path)?.type)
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
      typeof value === "object" &&
      value !== null &&
      !isStringKeyedMapAtPath(schema, nextPath) &&
      (isRecord(value) ||
        (isPlainMap(value) &&
          value.size > 0 &&
          isStructAtPath(schema, nextPath)))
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
export function isPlainRecord(
  value: unknown,
): value is Record<string, unknown> {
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

/** Whether a value is a list with an object that sets a field, at any depth. */
function holdsRecord(value: unknown): value is unknown[] {
  return (
    Array.isArray(value) &&
    value.some((item) => isRecord(item) || holdsRecord(item))
  );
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
 * the type of the field, which `{}`, plain-object map entries, and ArrayBuffers
 * need: `{}` is only valid for a struct or string-keyed map, and an ArrayBuffer
 * is only valid for a binary column.
 */
function assertSupportedValue(
  value: unknown,
  field: string,
  row: number,
  typeOf?: () => DataType | undefined,
  inMap?: boolean,
  convertedMaps?: WeakSet<Map<unknown, unknown>>,
): void {
  let resolved: DataType | undefined;
  let hasType = false;
  const getType = (): DataType | undefined => {
    if (!hasType) {
      resolved = typeOf?.();
      hasType = true;
    }
    return resolved;
  };
  if (Array.isArray(value)) {
    if (inMap && DataType.isMap(unwrapDictionary(getType()))) {
      throw new Error(
        `Unsupported object value for field ${field} at row ${row}.`,
      );
    }
    for (const [index, item] of value.entries()) {
      if (typeof index === "number" && isPrimitive(item)) {
        continue;
      }
      assertSupportedValue(
        item,
        `${field}[${index}]`,
        row,
        typeOf && (() => arrayItemType(getType(), index, inMap === true)),
        inMap ?? false,
        convertedMaps,
      );
    }
  } else if (isRecord(value)) {
    if (inMap) {
      const type = getType();
      if (type !== undefined && !acceptsPlainRecord(type)) {
        throw new Error(
          `Unsupported object value for field ${field} at row ${row}.`,
        );
      }
    }
    for (const [name, child] of Object.entries(value)) {
      if (isPrimitive(child)) {
        continue;
      }
      assertSupportedValue(
        child,
        `${field}.${name}`,
        row,
        typeOf && (() => recordChildType(getType(), name)),
        inMap ??
          (typeOf !== undefined && isStringKeyedMap(getType())
            ? true
            : undefined),
        convertedMaps,
      );
    }
  } else if (isMap(value) && (inMap || convertedMaps?.has(value))) {
    const type = unwrapDictionary(getType());
    if (DataType.isStruct(type) && isPlainMap(value)) {
      for (const [name, child] of value) {
        if (isPrimitive(child)) {
          continue;
        }
        assertSupportedValue(
          child,
          `${field}.${String(name)}`,
          row,
          () =>
            typeof name === "string" ? recordChildType(type, name) : undefined,
          true,
          convertedMaps,
        );
      }
    } else if (DataType.isMap(type)) {
      const fromPlainObject = convertedMaps?.has(value) === true;
      const [keyField, valueField] = type.children[0].type.children;
      let index = 0;
      for (const [key, item] of value) {
        const name = typeof key === "object" ? index : String(key);
        const childField = fromPlainObject
          ? `${field}.${String(key)}`
          : `${field}[${name}]`;
        if (!isPrimitive(key)) {
          assertSupportedValue(
            key,
            childField,
            row,
            () => keyField?.type,
            true,
            convertedMaps,
          );
        }
        if (!isPrimitive(item)) {
          assertSupportedValue(
            item,
            childField,
            row,
            () => valueField?.type,
            true,
            convertedMaps,
          );
        }
        index += 1;
      }
    }
  } else if (
    isEmptyRecord(value)
      ? typeOf !== undefined && !acceptsPlainRecord(getType())
      : (inMap &&
          !isPrimitive(value) &&
          DataType.isMap(unwrapDictionary(getType()))) ||
        (isUnsupportedObject(value) &&
          !(isAnyArrayBuffer(value) && takesBytes(getType())))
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

export function arrayItemType(
  type: DataType | undefined,
  index: number,
  inMap = false,
): DataType | undefined {
  const inner = inMap ? unwrapDictionary(type) : type;
  if (inMap && DataType.isStruct(inner)) {
    return inner.children[index]?.type;
  }
  return inner !== undefined && !DataType.isMap(inner)
    ? collectionFields(inner)[0]?.type
    : undefined;
}

export function defineOwnDataProperty(
  target: Record<string, unknown>,
  key: string,
  value: unknown,
): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    writable: true,
    configurable: true,
  });
}

const fnToString = Function.prototype.toString;
const protoAccessorDesc = Object.getOwnPropertyDescriptor(
  Object.prototype,
  "__proto__",
);
const protoGetterStr =
  typeof protoAccessorDesc?.get === "function"
    ? fnToString.call(protoAccessorDesc.get)
    : undefined;
const protoSetterStr =
  typeof protoAccessorDesc?.set === "function"
    ? fnToString.call(protoAccessorDesc.set)
    : undefined;
const objectProtoBuiltinStrings = new Map<string, string>();
for (const key of Object.getOwnPropertyNames(Object.prototype)) {
  if (key === "__proto__") {
    continue;
  }
  const desc = Object.getOwnPropertyDescriptor(Object.prototype, key);
  if (desc !== undefined && typeof desc.value === "function") {
    objectProtoBuiltinStrings.set(key, fnToString.call(desc.value));
  }
}

function isCrossRealmNativeFn(fn: unknown, expectedStr: string): boolean {
  if (typeof fn !== "function") {
    return false;
  }
  try {
    return !(fn instanceof Function) && fnToString.call(fn) === expectedStr;
  } catch {
    return false;
  }
}

export function isUntouchedCrossRealmBuiltin(
  prototype: object,
  key: string,
): boolean {
  try {
    const desc = Object.getOwnPropertyDescriptor(prototype, key);
    if (desc === undefined || desc.enumerable) {
      return false;
    }
    if (key === "__proto__") {
      return (
        protoGetterStr !== undefined &&
        protoSetterStr !== undefined &&
        isCrossRealmNativeFn(desc.get, protoGetterStr) &&
        isCrossRealmNativeFn(desc.set, protoSetterStr)
      );
    }
    const expected = objectProtoBuiltinStrings.get(key);
    return (
      expected !== undefined &&
      desc.get === undefined &&
      isCrossRealmNativeFn(desc.value, expected)
    );
  } catch {
    return false;
  }
}

export function isUntouchedBuiltinValue(
  record: object,
  key: string,
  value: unknown,
): boolean {
  if (key === "__proto__") {
    try {
      return value === Object.getPrototypeOf(record);
    } catch {
      return false;
    }
  }
  const expected = objectProtoBuiltinStrings.get(key);
  if (expected === undefined) {
    return false;
  }
  return (
    value === (Object.prototype as Record<string, unknown>)[key] ||
    isCrossRealmNativeFn(value, expected)
  );
}

export function isCrossRealmObjectPrototype(prototype: unknown): boolean {
  if (typeof prototype !== "object" || prototype === null) {
    return false;
  }
  try {
    if (Object.getPrototypeOf(prototype) !== null) {
      return false;
    }
    for (const key of objectProtoBuiltinStrings.keys()) {
      if (isUntouchedCrossRealmBuiltin(prototype, key)) {
        if (
          key !== "constructor" ||
          Object.getOwnPropertyDescriptor(prototype, "constructor")?.value
            .prototype === prototype
        ) {
          return true;
        }
      }
    }
    return isUntouchedCrossRealmBuiltin(prototype, "__proto__");
  } catch {
    return false;
  }
}

export function createRecordSnapshot(
  source: Record<string, unknown>,
  resolved: [string, unknown][],
): Record<string, unknown> {
  const overlay: Record<string, unknown> = Object.create(
    Object.getPrototypeOf(source),
  );
  const resolvedKeys = new Set<string>();
  for (const [name, plain] of resolved) {
    defineOwnDataProperty(overlay, name, plain);
    resolvedKeys.add(name);
  }
  return new Proxy(overlay, {
    get(target, prop) {
      if (typeof prop === "string" && resolvedKeys.has(prop)) {
        return target[prop];
      }
      return Reflect.get(source, prop, source);
    },
    has(_target, prop) {
      if (typeof prop === "string" && resolvedKeys.has(prop)) {
        return true;
      }
      return Reflect.has(source, prop);
    },
    getOwnPropertyDescriptor(target, prop) {
      if (typeof prop === "string" && resolvedKeys.has(prop)) {
        return Reflect.getOwnPropertyDescriptor(target, prop);
      }
      const desc = Reflect.getOwnPropertyDescriptor(source, prop);
      if (desc === undefined) {
        return undefined;
      }
      return {
        get: () => Reflect.get(source, prop, source),
        enumerable: false,
        configurable: true,
      };
    },
    ownKeys(target) {
      return Reflect.ownKeys(target);
    },
  });
}

function acceptsPlainRecord(type: DataType | undefined): boolean {
  return DataType.isStruct(type) || isStringKeyedMap(type);
}

export function recordChildType(
  type: DataType | undefined,
  name: string,
): DataType | undefined {
  if (DataType.isStruct(type)) {
    return type.children.find((child) => child.name === name)?.type;
  }
  if (isStringKeyedMap(type)) {
    return type.children[0].type.children[1]?.type;
  }
  return undefined;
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
  evidence: DataType | DeferredTypeEvidence | RecordListEvidence | undefined,
): string {
  if (evidence === undefined) {
    return "an unsupported value";
  }
  if (evidence instanceof RecordListEvidence) {
    return "List<Struct>";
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

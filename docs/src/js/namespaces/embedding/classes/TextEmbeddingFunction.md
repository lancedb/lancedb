[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [embedding](../README.md) / TextEmbeddingFunction

# Class: `abstract` TextEmbeddingFunction&lt;M&gt;

an abstract class for implementing embedding functions that take text as input

## Extends

- [`EmbeddingFunction`](EmbeddingFunction.md)&lt;`string`, `M`&gt;

## Type Parameters

• **M** *extends* [`FunctionOptions`](../interfaces/FunctionOptions.md) = [`FunctionOptions`](../interfaces/FunctionOptions.md)

## Constructors

### new TextEmbeddingFunction()

```ts
new TextEmbeddingFunction<M>(): TextEmbeddingFunction<M>
```

#### Returns

[`TextEmbeddingFunction`](TextEmbeddingFunction.md)&lt;`M`&gt;

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`constructor`](EmbeddingFunction.md#constructors)

## Properties

### maxRetries

```ts
maxRetries: number = 7;
```

Maximum number of additional attempts for a failed embedding call.
Must be a nonnegative safe integer. Defaults to 7. Set to 0 to disable
retries. The delay between attempts is capped at 60 seconds.

Set this in your subclass to apply the same limit when LanceDB
reconstructs the embedding function from table metadata.

#### Example

```ts
// In your EmbeddingFunction subclass
override maxRetries = 0;
```

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`maxRetries`](EmbeddingFunction.md#maxretries)

## Methods

### computeQueryEmbeddings()

```ts
computeQueryEmbeddings(data): Promise<
  | Float32Array
  | Float64Array
  | Uint8Array
  | number[]
  | ArrayBufferView & ArrayLike<number> & object
  | ArrayBufferView & ArrayLike<number> & object>
```

Compute the embeddings for a single query

#### Parameters

* **data**: `string`

#### Returns

`Promise`&lt;
  \| `Float32Array`
  \| `Float64Array`
  \| `Uint8Array`
  \| `number`[]
  \| `ArrayBufferView` & `ArrayLike`&lt;`number`&gt; & `object`
  \| `ArrayBufferView` & `ArrayLike`&lt;`number`&gt; & `object`&gt;

#### Overrides

[`EmbeddingFunction`](EmbeddingFunction.md).[`computeQueryEmbeddings`](EmbeddingFunction.md#computequeryembeddings)

***

### computeQueryEmbeddingsWithRetry()

```ts
computeQueryEmbeddingsWithRetry(data): Promise<Float32Array | Float64Array | Uint8Array | number[]>
```

Compute a query embedding with up to [maxRetries](EmbeddingFunction.md#maxretries) retries.

#### Parameters

* **data**: `string`

#### Returns

`Promise`&lt;`Float32Array` \| `Float64Array` \| `Uint8Array` \| `number`[]&gt;

#### Example

```ts
const vector = await func.computeQueryEmbeddingsWithRetry("hello");
```

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`computeQueryEmbeddingsWithRetry`](EmbeddingFunction.md#computequeryembeddingswithretry)

***

### computeSourceEmbeddings()

```ts
computeSourceEmbeddings(data): Promise<number[][] | Float32Array[] | Float64Array[]>
```

Creates a vector representation for the given values.

#### Parameters

* **data**: `string`[]

#### Returns

`Promise`&lt;`number`[]&#91;&#93; \| `Float32Array`[] \| `Float64Array`[]&gt;

#### Overrides

[`EmbeddingFunction`](EmbeddingFunction.md).[`computeSourceEmbeddings`](EmbeddingFunction.md#computesourceembeddings)

***

### computeSourceEmbeddingsWithRetry()

```ts
computeSourceEmbeddingsWithRetry(data): Promise<number[][] | Float32Array[] | Float64Array[]>
```

Compute source embeddings with up to [maxRetries](EmbeddingFunction.md#maxretries) retries.

#### Parameters

* **data**: `string`[]

#### Returns

`Promise`&lt;`number`[]&#91;&#93; \| `Float32Array`[] \| `Float64Array`[]&gt;

#### Example

```ts
const vectors = await func.computeSourceEmbeddingsWithRetry(["hello", "world"]);
```

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`computeSourceEmbeddingsWithRetry`](EmbeddingFunction.md#computesourceembeddingswithretry)

***

### embeddingDataType()

```ts
embeddingDataType(): Float<Floats>
```

The datatype of the embeddings

#### Returns

`Float`&lt;`Floats`&gt;

#### Overrides

[`EmbeddingFunction`](EmbeddingFunction.md).[`embeddingDataType`](EmbeddingFunction.md#embeddingdatatype)

***

### generateEmbeddings()

```ts
abstract generateEmbeddings(texts, ...args): Promise<number[][] | Float32Array[] | Float64Array[]>
```

#### Parameters

* **texts**: `string`[]

* ...**args**: `any`[]

#### Returns

`Promise`&lt;`number`[]&#91;&#93; \| `Float32Array`[] \| `Float64Array`[]&gt;

***

### getSensitiveKeys()

```ts
protected getSensitiveKeys(): string[]
```

Provide a list of keys in the function options that should be treated as
sensitive. If users pass raw values for these keys, they will be rejected.

#### Returns

`string`[]

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`getSensitiveKeys`](EmbeddingFunction.md#getsensitivekeys)

***

### init()?

```ts
optional init(): Promise<void>
```

Optionally load any resources needed for the embedding function.

This method is called after the embedding function has been initialized
but before any embeddings are computed. It is useful for loading local models
or other resources that are needed for the embedding function to work.

#### Returns

`Promise`&lt;`void`&gt;

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`init`](EmbeddingFunction.md#init)

***

### isRetryableError()

```ts
protected isRetryableError(error): boolean
```

Whether an embedding failure should be retried. Authentication and table
metadata approval errors are raised immediately. HTTP 4xx errors also fail
immediately, except for 408, 409 and 429. Override this method to handle
provider-specific errors.

#### Parameters

* **error**: `unknown`

#### Returns

`boolean`

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`isRetryableError`](EmbeddingFunction.md#isretryableerror)

***

### ndims()

```ts
ndims(): undefined | number
```

The number of dimensions of the embeddings

#### Returns

`undefined` \| `number`

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`ndims`](EmbeddingFunction.md#ndims)

***

### resolveVariables()

```ts
protected resolveVariables(config): Partial<M>
```

Apply variables to the config.

Secret variables, the default for
`EmbeddingFunctionRegistry.setVar`, only resolve in the keys
returned by [getSensitiveKeys](TextEmbeddingFunction.md#getsensitivekeys).

#### Parameters

* **config**: `Partial`&lt;`M`&gt;

#### Returns

`Partial`&lt;`M`&gt;

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`resolveVariables`](EmbeddingFunction.md#resolvevariables)

***

### sourceField()

```ts
sourceField(): [DataType<Type, any>, Map<string, EmbeddingFunction<any, FunctionOptions>>]
```

sourceField is used in combination with `LanceSchema` to provide a declarative data model

#### Returns

[`DataType`&lt;`Type`, `any`&gt;, `Map`&lt;`string`, [`EmbeddingFunction`](EmbeddingFunction.md)&lt;`any`, [`FunctionOptions`](../interfaces/FunctionOptions.md)&gt;&gt;]

#### See

[LanceSchema](../functions/LanceSchema.md)

#### Overrides

[`EmbeddingFunction`](EmbeddingFunction.md).[`sourceField`](EmbeddingFunction.md#sourcefield)

***

### toJSON()

```ts
toJSON(): Record<string, any>
```

Get the original arguments to the constructor, to serialize them so they
can be used to recreate the embedding function later.

#### Returns

`Record`&lt;`string`, `any`&gt;

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`toJSON`](EmbeddingFunction.md#tojson)

***

### vectorField()

```ts
vectorField(optionsOrDatatype?): [DataType<Type, any>, Map<string, EmbeddingFunction<any, FunctionOptions>>]
```

vectorField is used in combination with `LanceSchema` to provide a declarative data model

#### Parameters

* **optionsOrDatatype?**: `DataType`&lt;`Type`, `any`&gt; \| `Partial`&lt;[`FieldOptions`](../interfaces/FieldOptions.md)&lt;`DataType`&lt;`Type`, `any`&gt;&gt;&gt;
    The options for the field

#### Returns

[`DataType`&lt;`Type`, `any`&gt;, `Map`&lt;`string`, [`EmbeddingFunction`](EmbeddingFunction.md)&lt;`any`, [`FunctionOptions`](../interfaces/FunctionOptions.md)&gt;&gt;]

#### See

[LanceSchema](../functions/LanceSchema.md)

#### Inherited from

[`EmbeddingFunction`](EmbeddingFunction.md).[`vectorField`](EmbeddingFunction.md#vectorfield)

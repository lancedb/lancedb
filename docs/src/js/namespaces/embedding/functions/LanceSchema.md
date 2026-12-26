[**@lancedb/lancedb**](../../../README.md) • **Docs**

***

[@lancedb/lancedb](../../../globals.md) / [embedding](../README.md) / LanceSchema

# Function: LanceSchema()

```ts
function LanceSchema(fields): Schema
```

Create a schema with embedding functions.

When a source field has no matching `vectorField()`, `createTable` adds the
missing `vector` field if there are rows and the embedding function or a
supplied vector provides its width. Empty tables have only the declared
fields. Declare the vector field with `vectorField()` or add the column before
writing rows that need embeddings.

## Parameters

* **fields**: `Record`&lt;`string`, `object` \| [`object`, `Map`&lt;`string`, [`EmbeddingFunction`](../classes/EmbeddingFunction.md)&lt;`any`, [`FunctionOptions`](../interfaces/FunctionOptions.md)&gt;&gt;]&gt;

## Returns

`Schema`

Schema

## Example

```ts
class MyEmbeddingFunction extends EmbeddingFunction {
// ...
}
const func = new MyEmbeddingFunction();
const schema = LanceSchema({
  id: new Int32(),
  text: func.sourceField(new Utf8()),
  vector: func.vectorField(),
  // optional: specify the datatype and/or dimensions
  vector2: func.vectorField({ datatype: new Float32(), dims: 3}),
});

const table = await db.createTable("my_table", data, { schema });
```

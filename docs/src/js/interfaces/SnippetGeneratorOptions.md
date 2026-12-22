[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / SnippetGeneratorOptions

# Interface: SnippetGeneratorOptions

Options for creating a [SnippetGenerator](../classes/SnippetGenerator.md) with [Table.snippetGenerator](../classes/Table.md#snippetgenerator).

## Properties

### maxChars?

```ts
optional maxChars: number;
```

Maximum number of source Unicode scalar values in the returned excerpt,
measured before HTML escaping and `<mark>` tags are added.

Must be an integer between `0` and `4294967295`. Defaults to `200`.

***

### phrase?

```ts
optional phrase: boolean;
```

Match an ordered phrase using the index tokenizer's token position gaps.

Defaults to `false`, which matches individual analyzed query terms and
picks the excerpt window with the most distinct matching terms.

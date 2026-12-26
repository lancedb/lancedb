[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / SnippetGenerator

# Class: SnippetGenerator

Reusable generator that builds highlighted HTML excerpts from text already
returned by a search.

Create one with [Table.snippetGenerator](Table.md#snippetgenerator). The generator snapshots the
FTS index configuration at creation time for both LanceDB Embedded and
LanceDB Enterprise tables. Recreate it after changing the index.

It matches analyzed terms (or an explicit phrase when `phrase: true`) using
the index tokenizer and does not parse fuzzy, Boolean, or other query syntax.
It matches whole terms, so a row found by a prefix or fuzzy match can have no
excerpt. Phrase mode ignores `slop`. For a phrase query with `slop`, leave
`phrase` off to highlight its terms.
Supports simple, whitespace, raw and ICU text tokenizers.

## Example

```ts
const generator = await table.snippetGenerator("doc_idx", "running cafes", {
  maxChars: 120,
});
const excerpt = await generator.snippet("Running in cafés is fun.");
// "<mark>Running</mark> in <mark>cafés</mark> is fun."
```

## Methods

### snippet()

```ts
snippet(text): Promise<null | string>
```

Build an escaped HTML excerpt with matching tokens wrapped in `<mark>`
tags, or `null` when no complete match fits within `maxChars`. A row that
matched the search can still return `null`. Show the original text in that
case and escape it first.

Source text is HTML-escaped (`&`, `<`, `>`, `"`, `'`) after selecting the
window so `<mark>` tags are the only HTML markup added. The generator can
be reused across many calls without additional table or server reads.

#### Parameters

* **text**: `string`
    Source document text to highlight (at most 1 MiB).

#### Returns

`Promise`&lt;`null` \| `string`&gt;

Escaped HTML excerpt with `<mark>` highlights, or `null` if no
fitting match is found.

#### Example

```ts
const excerpt = await generator.snippet("A & <B> Running in cafés");
// "A &amp; &lt;B&gt; <mark>Running</mark> in <mark>cafés</mark>"
```

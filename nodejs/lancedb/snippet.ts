// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import { bindErrorTranslator } from "./errors";
import { NativeSnippetGenerator } from "./native.js";

/**
 * Options for creating a {@link SnippetGenerator} with {@link Table.snippetGenerator}.
 */
export interface SnippetGeneratorOptions {
  /**
   * Match an ordered phrase using the index tokenizer's token position gaps.
   *
   * Defaults to `false`, which matches individual analyzed query terms and
   * picks the excerpt window with the most distinct matching terms.
   */
  phrase?: boolean;

  /**
   * Maximum number of source Unicode scalar values in the returned excerpt,
   * measured before HTML escaping and `<mark>` tags are added.
   *
   * Must be an integer between `0` and `4294967295`. Defaults to `200`.
   */
  maxChars?: number;
}

/**
 * Reusable generator that builds highlighted HTML excerpts from text already
 * returned by a search.
 *
 * Create one with {@link Table.snippetGenerator}. The generator snapshots the
 * FTS index configuration at creation time for both LanceDB Embedded and
 * LanceDB Enterprise tables. Recreate it after changing the index.
 *
 * It matches analyzed terms (or an explicit phrase when `phrase: true`) using
 * the index tokenizer and does not parse fuzzy, Boolean, or other query syntax.
 * It matches whole terms, so a row found by a prefix or fuzzy match can have no
 * excerpt. Phrase mode ignores `slop`. For a phrase query with `slop`, leave
 * `phrase` off to highlight its terms.
 * Supports simple, whitespace, raw and ICU text tokenizers.
 *
 * @example
 * ```ts
 * const generator = await table.snippetGenerator("doc_idx", "running cafes", {
 *   maxChars: 120,
 * });
 * const excerpt = await generator.snippet("Running in cafés is fun.");
 * // "<mark>Running</mark> in <mark>cafés</mark> is fun."
 * ```
 *
 * @hideconstructor
 */
export class SnippetGenerator {
  private readonly inner: NativeSnippetGenerator;

  private constructor(inner: NativeSnippetGenerator) {
    if (!(inner instanceof NativeSnippetGenerator)) {
      throw new Error(
        "SnippetGenerator instances come from Table.snippetGenerator",
      );
    }
    this.inner = bindErrorTranslator(inner);
  }

  /** @ignore */
  static fromNative(inner: NativeSnippetGenerator): SnippetGenerator {
    return new SnippetGenerator(inner);
  }

  /**
   * Build an escaped HTML excerpt with matching tokens wrapped in `<mark>`
   * tags, or `null` when no complete match fits within `maxChars`. A row that
   * matched the search can still return `null`. Show the original text in that
   * case and escape it first.
   *
   * Source text is HTML-escaped (`&`, `<`, `>`, `"`, `'`) after selecting the
   * window so `<mark>` tags are the only HTML markup added. The generator can
   * be reused across many calls without additional table or server reads.
   *
   * @param text - Source document text to highlight (at most 1 MiB).
   * @returns Escaped HTML excerpt with `<mark>` highlights, or `null` if no
   * fitting match is found.
   * @example
   * ```ts
   * const excerpt = await generator.snippet("A & <B> Running in cafés");
   * // "A &amp; &lt;B&gt; <mark>Running</mark> in <mark>cafés</mark>"
   * ```
   */
  async snippet(text: string): Promise<string | null> {
    return (await this.inner.snippet(text)) ?? null;
  }
}
